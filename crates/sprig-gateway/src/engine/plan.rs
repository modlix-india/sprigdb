//! Binding a statement to an engine table, and its plan.
//!
//! The statement is the text the gateway's layers produced: names mapped
//! to physical schemas (`t<tenant>_d<db>_g<group>_s<shard>`), row-level
//! security predicates written in. Binding resolves its one table, checks
//! the shape is in the prototype's subset, and compiles its expressions once.
//!
//! | Statement | Plan |
//! |---|---|
//! | `SELECT cols FROM t WHERE pk = e [AND rest]` | `Point`: one key get, `rest` as a filter (no optimizer) |
//! | the same, with `e` of a type compared with the key in another type | the whole `WHERE` over a scan (`Plan::unkeyed`) |
//! | `SELECT cols FROM t WHERE pk BETWEEN / < / > ...` | `PkRange` |
//! | `SELECT cols FROM t WHERE pk IN (c1, c2, ...)` | `PkIn`: one key get per constant, in key order |
//! | `SELECT cols FROM t WHERE pk1 = e` (a composite key's first columns) | `PkPrefix`: the rows sharing those key parts |
//! | `SELECT cols FROM t WHERE ix = e ...` | `IndexEq` on a secondary index's first column |
//! | `SELECT cols FROM t [WHERE f] [ORDER BY pk] [LIMIT n]` | `Full` scan in key order |
//! | `INSERT INTO t [(cols)] VALUES (...), ...` | rows built and checked |
//! | `UPDATE t SET c = e, ... WHERE ...`, `DELETE FROM t WHERE ...` | the same access paths |
//!
//! Anything else naming an engine table answers `ER_SPRIG_NOT_ON_ENGINE`;
//! a statement naming no engine table is not the engine's ([`bind`] gives
//! `None`) and goes on to MariaDB as before.

use std::sync::Arc;

use bytes::Bytes;
use sprig_catalog::TenantCatalog;
use sprig_catalog::store::Namespace;
use sprig_common::ids::{DbId, TenantId};
use sprig_common::{Result, SprigError};
use sqlparser::ast::{
    Expr, FromTable, GroupByExpr, Ident, LimitClause, ObjectName, ObjectNamePart, OrderByKind,
    OrderBySort, Query, Select, SelectItem, SetExpr, Statement, TableFactor, TableObject,
    TableWithJoins, Value as SqlValue,
};

use super::catalog::EngineCatalog;
use super::expr::{CExpr, Cmp, Compiler};
use super::not_on_engine;
use super::table::{self, TableDef};

/// The tenant's names as binding sees them.
pub(crate) trait Names {
    /// Whether database `db` is engine-backed.
    fn engine_db(&self, db: DbId) -> bool;
    /// The engine table `name` of `db`, if any.
    fn table(&self, db: DbId, name: &str) -> Option<Arc<table::Parsed>>;
    /// Whether `db` has another relation (a view, ...) called `name`.
    fn other_relation(&self, db: DbId, name: &str) -> bool;
    /// The logical name of `db`.
    fn db_name(&self, db: DbId) -> String;
    /// The database with logical name `name`.
    fn db_by_name(&self, name: &str) -> Option<DbId>;
    /// The catalog version.
    fn version(&self) -> u64;
    /// The view `name` of `db`, if any (`Err`: one the engine can't read).
    fn view(
        &self,
        _db: DbId,
        _name: &str,
    ) -> Option<Arc<std::result::Result<super::view::ViewDef, String>>> {
        None
    }
    /// The sequence `name` of `db`, if any.
    fn sequence(&self, _db: DbId, _name: &str) -> Option<Arc<super::sequence::SeqEntry>> {
        None
    }
    /// The foreign keys whose parent is table `name` of `db`: each child
    /// table's definition and the key's position among its foreign keys.
    fn referencing(&self, _db: DbId, _name: &str) -> Vec<(Arc<TableDef>, usize)> {
        Vec::new()
    }
    /// The MongoDB collection `name` of the MongoDB database of `db`'s
    /// name, read as a table (`engine::collection`), if any.
    fn collection(&self, _db: DbId, _name: &str) -> Option<Arc<super::collection::CollTable>> {
        None
    }
    /// The stream `name` of `db`, read as a table (`engine::streamtable`),
    /// if any.
    fn stream(&self, _db: DbId, _name: &str) -> Option<Arc<super::streamtable::StreamSource>> {
        None
    }
    /// The tenant's `lower_case_table_names`: `true` when database and
    /// table names compare in lower case, `false` (the default) when they
    /// compare exactly as written.
    fn lower_case(&self) -> bool {
        false
    }
}

/// [`Names`] over a catalog snapshot.
pub(crate) struct CatalogNames<'a> {
    /// The snapshot.
    pub cat: &'a TenantCatalog,
    /// Its engine module state.
    pub eng: &'a EngineCatalog,
    /// The tenant's `lower_case_table_names`: database and table names
    /// compare in lower case, or exactly as written (MariaDB on Linux).
    pub lower_case: bool,
}

impl CatalogNames<'_> {
    /// `name` in the form the catalog looks names up by.
    fn key(&self, name: &str) -> String {
        sprig_catalog::ddl::database_key(name, self.lower_case)
    }
}

impl Names for CatalogNames<'_> {
    fn engine_db(&self, db: DbId) -> bool {
        self.eng.dbs.contains(&db)
    }
    fn table(&self, db: DbId, name: &str) -> Option<Arc<table::Parsed>> {
        self.eng.table(db, name, self.lower_case).cloned()
    }
    fn other_relation(&self, db: DbId, name: &str) -> bool {
        // A MongoDB collection's catalog object isn't one: the collection
        // reads and writes through its own path. Nor is a key-value
        // namespace's (`engine::kvcat`): its relations read as Redis
        // tables (`engine::redistable`).
        self.cat
            .object(db, Namespace::Relation, &self.key(name))
            .is_some_and(|o| {
                !matches!(
                    o.kind,
                    sprig_catalog::store::ObjectKind::Collection
                        | sprig_catalog::store::ObjectKind::KvNamespace
                )
            })
    }
    fn db_name(&self, db: DbId) -> String {
        self.cat
            .databases
            .get(db)
            .map_or_else(String::new, |d| d.name.clone())
    }
    fn db_by_name(&self, name: &str) -> Option<DbId> {
        self.cat.database(&self.key(name)).map(|d| d.db_id)
    }
    fn version(&self) -> u64 {
        self.cat.version
    }
    fn view(
        &self,
        db: DbId,
        name: &str,
    ) -> Option<Arc<std::result::Result<super::view::ViewDef, String>>> {
        self.eng.view(db, name, self.lower_case).cloned()
    }
    fn sequence(&self, db: DbId, name: &str) -> Option<Arc<super::sequence::SeqEntry>> {
        self.eng.sequence(db, name, self.lower_case).cloned()
    }
    fn collection(&self, db: DbId, name: &str) -> Option<Arc<super::collection::CollTable>> {
        let eng = crate::node_engine::engine().ok()?;
        super::collection::find(
            &eng,
            self.cat.tenant.0,
            db,
            &self.db_name(db),
            name,
            self.lower_case,
        )
    }
    fn stream(&self, db: DbId, name: &str) -> Option<Arc<super::streamtable::StreamSource>> {
        super::streamtable::find(self.cat.tenant.0, db, &self.db_name(db), name)
            // A queue reads through the same kind of source.
            .or_else(|| super::queuetable::find(self.cat, db, name, self.lower_case))
            // So does a Redis database's table.
            .or_else(|| {
                super::redistable::find(
                    self.cat.tenant.0,
                    db,
                    &self.db_name(db),
                    name,
                    self.lower_case,
                )
            })
    }
    fn referencing(&self, db: DbId, name: &str) -> Vec<(Arc<TableDef>, usize)> {
        if self.eng.refs.is_empty() {
            return Vec::new();
        }
        let Some(cands) = self.eng.refs.get(&name.to_lowercase()) else {
            return Vec::new();
        };
        let mut out = Vec::new();
        for &(object, i) in cands {
            let Some(Ok(child)) = self.eng.tables.get(&object).map(|p| p.as_ref().clone()) else {
                continue;
            };
            let f = &child.fks[i];
            let same_name = if self.lower_case {
                f.ref_table.eq_ignore_ascii_case(name)
            } else {
                f.ref_table == name
            };
            let ref_db = match &f.ref_db {
                None => Some(child.db),
                Some(n) => self.db_by_name(n),
            };
            if same_name && ref_db == Some(db) {
                out.push((child, i));
            }
        }
        out
    }
    fn lower_case(&self) -> bool {
        self.lower_case
    }
}

/// What binding needs to know about the session.
pub(crate) struct BindCtx<'a> {
    /// The tenant.
    pub tenant: TenantId,
    /// Its names.
    pub names: &'a dyn Names,
    /// The current database.
    pub current: Option<DbId>,
    /// `\` escapes in literals.
    pub backslash: bool,
}

/// One output column.
#[derive(Debug, Clone)]
pub(crate) struct OutCol {
    /// The table column.
    pub col: usize,
    /// The result name (alias or the name as written).
    pub name: Bytes,
    /// It comes from a `*`: a missing column privilege is the table's
    /// 1142, as both servers answer (SE1773).
    pub star: bool,
}

/// How rows are found.
#[derive(Debug, Clone)]
pub(crate) enum Access {
    /// One primary key.
    Point(Vec<CExpr>),
    /// A primary-key range (single-column keys): bounds and inclusivity.
    PkRange {
        lo: Option<(CExpr, bool)>,
        hi: Option<(CExpr, bool)>,
    },
    /// Equality on secondary index `ix`'s first column.
    IndexEq { ix: usize, val: CExpr },
    /// A one-column primary key among a list of constants (`pk IN (...)`):
    /// one key get each, in key order.
    PkIn(Vec<CExpr>),
    /// The first columns of a composite primary key by equality: the rows
    /// that share those key parts, in key order.
    PkPrefix(Vec<CExpr>),
    /// Every row, in key order.
    Full,
}

/// What an `INSERT` does with a row whose primary or unique key another
/// row has.
#[derive(Debug, Clone)]
pub(crate) enum OnDup {
    /// 1062 (a plain `INSERT`).
    Error,
    /// `INSERT IGNORE`: the row is skipped with a warning.
    Ignore,
    /// `REPLACE`: the rows in the way are deleted first.
    Replace,
    /// `ON DUPLICATE KEY UPDATE`: these columns of the row in the way are
    /// set, from expressions over that row's columns and then the new
    /// row's (`VALUES(c)`: position `columns + c`); with how many times
    /// the statement wrote `VALUES(c)` (MySQL warns of each: 1287).
    Update(Vec<(usize, CExpr)>, usize),
}

/// Row-level security on the existing row an `INSERT ... ON DUPLICATE KEY
/// UPDATE` updates or a `REPLACE` deletes, as for an `UPDATE` or a
/// `DELETE` of it (SE1760): the row must pass the `UPDATE` (or `DELETE`)
/// policies' `USING`, and an updated row's new version their `WITH CHECK`;
/// else 39363 and nothing changes. MariaDB's write triggers checked this
/// (`BEFORE UPDATE`, `BEFORE DELETE`).
#[derive(Debug, Clone)]
pub(crate) enum DupCheck {
    /// `REPLACE`: the `DELETE` policies' `USING` on the row in the way.
    Delete(CExpr),
    /// `ON DUPLICATE KEY UPDATE`: the `UPDATE` policies' `USING` on the
    /// row in the way, and their `WITH CHECK` on its new version.
    Update(CExpr, CExpr),
    /// A condition the engine can't evaluate (a subquery): a row the
    /// statement meets is refused (`ER_SPRIG_NOT_ON_ENGINE`), never
    /// written unchecked.
    Unreadable,
}

/// What a statement does.
#[derive(Debug, Clone)]
pub(crate) enum Op {
    /// A `SELECT`.
    Select { out: Vec<OutCol> },
    /// An `INSERT ... VALUES`.
    Insert {
        /// The column of each value position.
        cols: Vec<usize>,
        /// The rows' expressions (`None`: `DEFAULT`).
        rows: Vec<Vec<Option<CExpr>>>,
        /// What happens to a row whose key is taken.
        on_dup: OnDup,
        /// MariaDB's `RETURNING` columns: each row written comes back
        /// (empty: an OK; SE1564).
        returning: Vec<OutCol>,
    },
    /// An `UPDATE`.
    Update { sets: Vec<(usize, CExpr)> },
    /// A `DELETE`.
    Delete,
}

/// How a `SELECT` locks its rows (`FOR UPDATE`, `LOCK IN SHARE MODE`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct RowLock {
    /// An exclusive lock (`FOR UPDATE`); otherwise a shared one.
    pub exclusive: bool,
    /// What to do about a row another transaction holds.
    pub wait: sprig_engine::txn::Wait,
}

/// A bound statement.
#[derive(Debug, Clone)]
pub(crate) struct Plan {
    /// What it does.
    pub op: Op,
    /// The table.
    pub table: Arc<TableDef>,
    /// The logical database name (result metadata).
    pub db_name: Bytes,
    /// The table as the statement named it (result metadata).
    pub alias: Bytes,
    /// The table's stored name.
    pub org_table: Bytes,
    /// How rows are found (not for `INSERT`).
    pub access: Access,
    /// The rest of `WHERE`.
    pub filter: Option<CExpr>,
    /// The whole `WHERE` of a `Point` plan: what the statement filters a
    /// scan by when a key value can't be made from its constant (a string
    /// key compared with a number compares as numbers, row by row).
    pub unkeyed: Option<CExpr>,
    /// The rows are read from the last key to the first: `ORDER BY pk
    /// DESC`, or `ORDER BY pk` over a key kept descending.
    pub reverse: bool,
    /// `LIMIT`.
    pub limit: Option<u64>,
    /// `OFFSET`.
    pub offset: u64,
    /// `?` placeholders.
    pub params: usize,
    /// The type each `?` takes from its context, if any.
    pub param_types: Vec<Option<table::ColType>>,
    /// Columns read (`SELECT` privilege), by index.
    pub read: Vec<bool>,
    /// Columns written (`INSERT` or `UPDATE` privilege), by index.
    pub written: Vec<bool>,
    /// The catalog version the plan was bound at.
    pub catalog_version: u64,
    /// The statement has an `ORDER BY` (on the primary key).
    pub ordered: bool,
    /// A `SELECT`'s locking clause.
    pub lock: Option<RowLock>,
    /// Row-level security's condition on the new row versions an `INSERT`
    /// or `UPDATE` writes (the policies' `WITH CHECK`, bound to the
    /// session): a row that doesn't meet it fails the statement.
    pub check: Option<CExpr>,
    /// Row-level security on the row in the way of an `INSERT ... ON
    /// DUPLICATE KEY UPDATE` or a `REPLACE` (SE1760).
    pub dup_check: Option<Box<DupCheck>>,
    /// A write through a view `WITH CHECK OPTION`: the condition each new
    /// row version must meet, and (database, view, MySQL's wording) for
    /// the error.
    pub view_check: Option<(CExpr, String, String, bool)>,
    /// The foreign keys an `INSERT`, `UPDATE` or `DELETE` must keep (none
    /// when the table has none either way).
    pub fks: Option<Arc<super::fk::Graph>>,
}

impl Plan {
    /// Whether the statement returns rows.
    pub(crate) fn is_select(&self) -> bool {
        matches!(self.op, Op::Select { .. })
    }

    /// The columns of the rows the statement answers: a `SELECT`'s, or an
    /// `INSERT ... RETURNING`'s (SE1564); `None` for an OK.
    pub(crate) fn answer_cols(&self) -> Option<&[OutCol]> {
        match &self.op {
            Op::Select { out } => Some(out),
            Op::Insert { returning, .. } if !returning.is_empty() => Some(returning),
            _ => None,
        }
    }
}

fn ident_parts(n: &ObjectName) -> Option<Vec<&Ident>> {
    n.0.iter()
        .map(|p| match p {
            ObjectNamePart::Identifier(i) => Some(i),
            ObjectNamePart::Function(_) => None,
        })
        .collect()
}

/// The database a physical schema name names, if it is one of the
/// tenant's (`t<tenant>_d<db>_g<group>_s<shard>`).
pub(crate) fn physical_db(tenant: TenantId, schema: &str) -> Option<DbId> {
    let rest = schema.strip_prefix('t')?;
    let (t, rest) = rest.split_once("_d")?;
    if t.parse::<u64>().ok()? != tenant.0 {
        return None;
    }
    let (d, rest) = rest.split_once("_g")?;
    let (g, s) = rest.split_once("_s")?;
    g.parse::<u32>().ok()?;
    s.parse::<u32>().ok()?;
    d.parse::<u32>().ok().map(DbId)
}

/// A resolved table reference.
pub(crate) enum Resolved {
    /// Not an engine database's.
    Elsewhere,
    /// An engine table.
    Engine(Arc<TableDef>, DbId),
}

/// `DUAL`, unquoted: the servers' dummy table, never a table of the
/// database (a table named so must be quoted).
pub(crate) fn is_dual(t: &sqlparser::ast::Ident) -> bool {
    t.quote_style.is_none() && t.value.eq_ignore_ascii_case("dual")
}

pub(crate) fn resolve(cx: &BindCtx<'_>, name: &ObjectName) -> Result<Resolved> {
    let parts = ident_parts(name).ok_or_else(|| not_on_engine("a table name"))?;
    let (db, table) = match parts.as_slice() {
        // `FROM DUAL` reads no table.
        [t] if is_dual(t) => return Ok(Resolved::Elsewhere),
        [t] => (cx.current, &t.value),
        [s, t] => {
            let db = physical_db(cx.tenant, &s.value).or_else(|| cx.names.db_by_name(&s.value));
            (db, &t.value)
        }
        _ => return Err(not_on_engine("a table name")),
    };
    let Some(db) = db.filter(|d| cx.names.engine_db(*d)) else {
        return Ok(Resolved::Elsewhere);
    };
    let Some(p) = cx.names.table(db, table) else {
        if cx.names.other_relation(db, table) {
            return Err(not_on_engine("a view or another relation kind"));
        }
        // A collection is read by the planner's path (a `SELECT`) and
        // written by `collwrite`; every other statement on one is refused.
        if cx.names.collection(db, table).is_some() {
            return Err(not_on_engine("this statement on a MongoDB collection"));
        }
        // A stream likewise (`engine::streamtable`); writes to it are the
        // stream layer's.
        if cx.names.stream(db, table).is_some() {
            return Err(not_on_engine(
                "this statement on a stream or a queue (queries read them as tables)",
            ));
        }
        return Err(SprigError::standard(
            1146,
            *b"42S02",
            format!("Table '{}.{table}' doesn't exist", cx.names.db_name(db)),
        ));
    };
    match &*p {
        Ok(def) => Ok(Resolved::Engine(Arc::clone(def), db)),
        Err(why) => Err(not_on_engine(why)),
    }
}

/// Whether `stmt` names an engine database's table anywhere: in a
/// subquery, a derived table, a common table expression, the source of an
/// `INSERT ... SELECT`, a join. [`bind`] plans only statements on one
/// engine table; any other statement that reads or writes rows and names
/// one must be refused, because MariaDB's copy of the table is empty.
/// A name that is no table of an engine database (a common table
/// expression's own name, a view) doesn't count.
pub(crate) fn names_engine_table(cx: &BindCtx<'_>, stmt: &Statement) -> bool {
    use std::ops::ControlFlow;
    sqlparser::ast::visit_relations(stmt, |name: &ObjectName| {
        let Some(parts) = ident_parts(name) else {
            return ControlFlow::Continue(());
        };
        let (db, table) = match parts.as_slice() {
            [t] => (cx.current, &t.value),
            [s, t] => (
                physical_db(cx.tenant, &s.value).or_else(|| cx.names.db_by_name(&s.value)),
                &t.value,
            ),
            _ => return ControlFlow::Continue(()),
        };
        match db.filter(|d| cx.names.engine_db(*d)) {
            Some(db)
                if cx.names.table(db, table).is_some()
                    || cx.names.collection(db, table).is_some()
                    || cx.names.stream(db, table).is_some() =>
            {
                ControlFlow::Break(())
            }
            _ => ControlFlow::Continue(()),
        }
    })
    .is_break()
}

/// The one engine table of a `FROM`: its definition, database, name as
/// written and alias.
type EngineFrom<'a> = (Arc<TableDef>, DbId, &'a ObjectName, Option<&'a Ident>);

/// Whether any table factor in `twj` names an engine database's table.
fn single_table<'a>(
    cx: &BindCtx<'_>,
    from: &'a [TableWithJoins],
) -> Result<Option<EngineFrom<'a>>> {
    let mut engine = false;
    let mut elsewhere = false;
    let mut found = None;
    let mut visit = |f: &'a TableFactor| -> Result<()> {
        match f {
            TableFactor::Table { name, alias, .. } => match resolve(cx, name)? {
                Resolved::Engine(def, db) => {
                    engine = true;
                    found = Some((def, db, name, alias.as_ref().map(|a| &a.name)));
                }
                Resolved::Elsewhere => elsewhere = true,
            },
            // Derived tables, functions: not a shape the prototype runs.
            _ => elsewhere = true,
        }
        Ok(())
    };
    for t in from {
        visit(&t.relation)?;
        for j in &t.joins {
            visit(&j.relation)?;
        }
    }
    if !engine {
        return Ok(None);
    }
    if elsewhere || from.len() != 1 || !from[0].joins.is_empty() {
        return Err(not_on_engine("a join"));
    }
    Ok(found)
}

/// The top-level `AND` terms of `e`.
fn conjuncts(e: CExpr, out: &mut Vec<CExpr>) {
    match e {
        CExpr::And(a, b) => {
            conjuncts(*a, out);
            conjuncts(*b, out);
        }
        other => out.push(other),
    }
}

/// Whether `e` reads no column (its value is fixed per execution).
fn constant(e: &CExpr) -> bool {
    match e {
        CExpr::Param(_) | CExpr::Lit(_) | CExpr::Now { .. } => true,
        CExpr::Exec(x) => x.session_clock,
        CExpr::Neg(a) | CExpr::Binary(a, _) => constant(a),
        CExpr::Arith(_, a, b) => constant(a) && constant(b),
        _ => false,
    }
}

/// Picks the access path from the conjuncts, leaving the rest as a filter;
/// with a `Point`, also the whole `WHERE`.
#[allow(clippy::too_many_lines)] // one block per access path, tried in order
fn access(def: &TableDef, filter: Option<CExpr>) -> (Access, Option<CExpr>, Option<CExpr>) {
    let Some(f) = filter else {
        return (Access::Full, None, None);
    };
    let mut terms = Vec::new();
    conjuncts(f, &mut terms);
    let rebuild = |terms: Vec<CExpr>| {
        terms
            .into_iter()
            .reduce(|a, b| CExpr::And(Box::new(a), Box::new(b)))
    };
    let eq_on = |t: &CExpr, col: usize| -> Option<CExpr> {
        match t {
            CExpr::Cmp(Cmp::Eq, a, b, _) => match (&**a, &**b) {
                (CExpr::Col(c), v) | (v, CExpr::Col(c)) if *c == col && constant(v) => {
                    Some(v.clone())
                }
                _ => None,
            },
            _ => None,
        }
    };
    // The whole primary key by equality.
    let mut pk_vals = Vec::new();
    let mut used = Vec::new();
    for &pc in &def.pk {
        if let Some(i) = terms.iter().position(|t| eq_on(t, pc).is_some()) {
            pk_vals.push(eq_on(&terms[i], pc).unwrap_or(CExpr::Lit(super::row::Datum::Null)));
            used.push(i);
        }
    }
    if pk_vals.len() == def.pk.len() {
        let whole = rebuild(terms.clone());
        // A key on a column prefix finds the rows that share the prefix:
        // the equality itself stays in the filter.
        let prefixed = def.pk_parts.iter().any(|kc| kc.prefix.is_some());
        let rest: Vec<CExpr> = terms
            .into_iter()
            .enumerate()
            .filter(|(i, _)| prefixed || !used.contains(i))
            .map(|(_, t)| t)
            .collect();
        return (Access::Point(pk_vals), rebuild(rest), whole);
    }
    // The first columns of a composite primary key (kept in the filter
    // too): the equalities found above, as far as they go without a gap.
    let leading = def
        .pk
        .iter()
        .take_while(|&&pc| terms.iter().any(|t| eq_on(t, pc).is_some()))
        .count();
    if leading > 0 && def.pk.len() > 1 {
        pk_vals.truncate(leading);
        return (Access::PkPrefix(pk_vals), rebuild(terms), None);
    }
    // A one-column primary key among constants (kept in the filter too).
    if let [pc] = def.pk[..]
        && def.pk_parts[0].prefix.is_none()
    {
        let list = terms.iter().find_map(|t| match t {
            CExpr::In(a, list, false, _)
                if matches!(&**a, CExpr::Col(c) if *c == pc) && list.iter().all(constant) =>
            {
                Some(list.clone())
            }
            _ => None,
        });
        if let Some(list) = list {
            return (Access::PkIn(list), rebuild(terms), None);
        }
    }
    // A range on a one-column primary key (kept in the filter too).
    if let [pc] = def.pk[..] {
        let mut lo: Option<(CExpr, bool)> = None;
        let mut hi: Option<(CExpr, bool)> = None;
        for t in &terms {
            match t {
                CExpr::Between(a, l, h, false, _)
                    if matches!(&**a, CExpr::Col(c) if *c == pc) && constant(l) && constant(h) =>
                {
                    lo = Some(((**l).clone(), true));
                    hi = Some(((**h).clone(), true));
                }
                CExpr::Cmp(op, a, b, _) => {
                    let (op, v) = match (&**a, &**b) {
                        (CExpr::Col(c), v) if *c == pc && constant(v) => (*op, v),
                        (v, CExpr::Col(c)) if *c == pc && constant(v) => (flip(*op), v),
                        _ => continue,
                    };
                    match op {
                        Cmp::Gt => lo = Some((v.clone(), false)),
                        Cmp::Ge => lo = Some((v.clone(), true)),
                        Cmp::Lt => hi = Some((v.clone(), false)),
                        Cmp::Le => hi = Some((v.clone(), true)),
                        _ => {}
                    }
                }
                _ => {}
            }
        }
        if lo.is_some() || hi.is_some() {
            return (Access::PkRange { lo, hi }, rebuild(terms), None);
        }
    }
    // Equality on a secondary index's first column (kept in the filter).
    for (ix, x) in def.indexes.iter().enumerate().filter(|(_, x)| !x.ignored) {
        if let Some(v) = terms.iter().find_map(|t| eq_on(t, x.cols[0])) {
            return (Access::IndexEq { ix, val: v }, rebuild(terms), None);
        }
    }
    (Access::Full, rebuild(terms), None)
}

fn flip(c: Cmp) -> Cmp {
    match c {
        Cmp::Lt => Cmp::Gt,
        Cmp::Le => Cmp::Ge,
        Cmp::Gt => Cmp::Lt,
        Cmp::Ge => Cmp::Le,
        o => o,
    }
}

fn number(e: &Expr) -> Result<u64> {
    match e {
        Expr::Value(v) => match &v.value {
            SqlValue::Number(n, _) => n.parse().map_err(|_| not_on_engine("LIMIT")),
            _ => Err(not_on_engine("LIMIT with a parameter")),
        },
        _ => Err(not_on_engine("LIMIT")),
    }
}

/// Binds `stmt`; `None` when it names no engine table.
///
/// # Errors
/// `ER_SPRIG_NOT_ON_ENGINE` for a statement on an engine table outside
/// the prototype's subset; 1146, 1054.
pub(crate) fn bind(cx: &BindCtx<'_>, stmt: &Statement) -> Result<Option<Plan>> {
    match stmt {
        Statement::Query(q) => bind_query(cx, q),
        Statement::Insert(ins) => bind_insert(cx, ins, None),
        Statement::Update(u) => {
            let Some((def, db, name, alias)) = single_table(cx, std::slice::from_ref(&u.table))?
            else {
                return Ok(None);
            };
            if assigns_user_vars(stmt) {
                return Err(not_on_engine("a user variable assigned inside UPDATE"));
            }
            if u.from.is_some() || !u.order_by.is_empty() || u.returning.is_some() {
                return Err(not_on_engine("this UPDATE form"));
            }
            let mut c = compiler(cx, &def, name, alias);
            let mut sets = Vec::new();
            let mut written = vec![false; def.columns.len()];
            for a in &u.assignments {
                let sqlparser::ast::AssignmentTarget::ColumnName(n) = &a.target else {
                    return Err(not_on_engine("a tuple assignment"));
                };
                let parts = ident_parts(n).ok_or_else(|| not_on_engine("a column"))?;
                let Some(last) = parts.last() else {
                    return Err(not_on_engine("a column"));
                };
                let ci = def
                    .column(&last.value)
                    .ok_or_else(|| super::expr::unknown_column(&last.value, "SET"))?;
                written[ci] = true;
                // `SET col = DEFAULT`: the column's default, whatever kind
                // it is (a generated column is worked out anyway).
                if let Expr::Identifier(i) = &a.value
                    && i.quote_style.is_none()
                    && i.value.eq_ignore_ascii_case("DEFAULT")
                {
                    if let Some(v) = default_of(&def.columns[ci])? {
                        sets.push((ci, v));
                    }
                    continue;
                }
                let v = c.compile(&a.value).map_err(in_set_value)?;
                assignable(&def, ci, &v)?;
                c.hint(&v, def.columns[ci].ty);
                let v = c.assigned(&a.value, v, &def.columns[ci]);
                sets.push((ci, v));
            }
            let filter = u.selection.as_ref().map(|w| c.compile(w)).transpose()?;
            let limit = u.limit.as_ref().map(number).transpose()?;
            finish(
                cx,
                c,
                Arc::clone(&def),
                db,
                name,
                alias,
                Op::Update { sets },
                filter,
                false,
                limit,
                0,
                written,
            )
        }
        Statement::Delete(d) => {
            let from = match &d.from {
                FromTable::WithFromKeyword(f) | FromTable::WithoutKeyword(f) => f,
            };
            // `DELETE t FROM ...` and `DELETE FROM t USING ...` name their
            // targets by alias: not one table's shape (`multiwrite`).
            if !d.tables.is_empty() || d.using.is_some() {
                return Err(not_on_engine("this DELETE form"));
            }
            let Some((def, db, name, alias)) = single_table(cx, from)? else {
                return Ok(None);
            };
            if !d.tables.is_empty()
                || d.using.is_some()
                || !d.order_by.is_empty()
                || d.returning.is_some()
            {
                return Err(not_on_engine("this DELETE form"));
            }
            let mut c = compiler(cx, &def, name, alias);
            let filter = d.selection.as_ref().map(|w| c.compile(w)).transpose()?;
            let limit = d.limit.as_ref().map(number).transpose()?;
            let n = def.columns.len();
            finish(
                cx,
                c,
                Arc::clone(&def),
                db,
                name,
                alias,
                Op::Delete,
                filter,
                false,
                limit,
                0,
                vec![false; n],
            )
        }
        _ => Ok(None),
    }
}

/// Refuses `SET column = byte string column` for a target that isn't a
/// string: a byte string column's value is text to a number column, while
/// a hexadecimal literal's bytes are a number, and only the literal is
/// told apart once evaluated.
fn assignable(def: &TableDef, target: usize, value: &CExpr) -> Result<()> {
    use table::ColType as T;
    super::expr::now_into(value, &def.columns[target])?;
    let bytes = |c: usize| {
        matches!(
            def.columns[c].ty,
            T::Binary { .. } | T::VarBinary { .. } | T::Blob { .. }
        )
    };
    let text = matches!(
        def.columns[target].ty,
        T::Char { .. } | T::VarChar { .. } | T::Text { .. }
    );
    if let CExpr::Col(src) = value
        && bytes(*src)
        && !bytes(target)
        && !text
    {
        return Err(not_on_engine(
            "a byte string column assigned to a column that isn't a string",
        ));
    }
    Ok(())
}

fn compiler<'a>(
    cx: &BindCtx<'_>,
    def: &'a TableDef,
    name: &ObjectName,
    alias: Option<&Ident>,
) -> Compiler<'a> {
    let mut quals = Vec::new();
    match alias {
        Some(a) => quals.push(a.value.clone()),
        None => {
            if let Some(Some(last)) = ident_parts(name).map(|p| p.last().map(|i| i.value.clone())) {
                quals.push(last);
            }
        }
    }
    Compiler {
        def,
        quals,
        params: 0,
        read: vec![false; def.columns.len()],
        backslash: cx.backslash,
        hints: Vec::new(),
    }
}

/// 1054 for a column an `UPDATE`'s `SET` value reads: in 'SELECT', as
/// MariaDB names it ('field list' on 3306), not the filter's 'WHERE'
/// (SE2011).
fn in_set_value(e: SprigError) -> SprigError {
    if matches!(
        e.kind,
        sprig_common::ErrorKind::Standard { errno: 1054, .. }
    ) && let Some(head) = e.message.strip_suffix(" in 'WHERE'")
    {
        return SprigError::standard(1054, *b"42S22", format!("{head} in 'SELECT'"));
    }
    e
}

/// What `SET col = DEFAULT` assigns: the column's default; `None` for a
/// generated column (worked out anyway).
fn default_of(col: &table::Column) -> Result<Option<CExpr>> {
    if col.generated.is_some() {
        return Ok(None);
    }
    Ok(Some(match &col.default {
        Some(table::ColDefault::Value(d)) => CExpr::Lit(d.clone()),
        Some(table::ColDefault::Expr(d)) => (*d.expr).clone(),
        None if col.nullable => CExpr::Lit(super::row::Datum::Null),
        _ => {
            return Err(not_on_engine(
                "SET column = DEFAULT for this column's kind of default",
            ));
        }
    }))
}

// The binders' common tail: always a plan, kept as their result type.
#[allow(clippy::too_many_arguments, clippy::unnecessary_wraps)]
fn finish(
    cx: &BindCtx<'_>,
    c: Compiler<'_>,
    def: Arc<TableDef>,
    db: DbId,
    name: &ObjectName,
    alias: Option<&Ident>,
    op: Op,
    filter: Option<CExpr>,
    reverse: bool,
    limit: Option<u64>,
    offset: u64,
    written: Vec<bool>,
) -> Result<Option<Plan>> {
    let (access, filter, unkeyed) = if matches!(op, Op::Insert { .. }) {
        (Access::Full, filter, None)
    } else {
        access(&def, filter)
    };
    let table_written = ident_parts(name)
        .and_then(|p| p.last().map(|i| i.value.clone()))
        .unwrap_or_default();
    let alias = alias.map_or_else(|| table_written.clone(), |a| a.value.clone());
    let db_name = cx.names.db_name(db);
    let fks = if matches!(op, Op::Select { .. }) {
        None
    } else {
        super::fk::Graph::build(cx, &def, db)
    };
    Ok(Some(Plan {
        op,
        db_name: Bytes::from(db_name),
        alias: Bytes::from(alias),
        org_table: Bytes::from(def.name.clone()),
        access,
        filter,
        unkeyed,
        reverse,
        limit,
        offset,
        params: c.params,
        param_types: c.hints,
        read: c.read,
        written,
        catalog_version: cx.names.version(),
        ordered: false,
        lock: None,
        check: None,
        dup_check: None,
        view_check: None,
        fks,
        table: def,
    }))
}

#[allow(clippy::too_many_lines)] // one pass over a SELECT's clauses
fn bind_query(cx: &BindCtx<'_>, q: &Query) -> Result<Option<Plan>> {
    // A query with common table expressions is never one engine table's
    // statement, and the names in its `FROM` may be the expressions' own:
    // the caller refuses it if it names an engine table anywhere
    // ([`names_engine_table`]).
    if q.with.is_some() {
        return Ok(None);
    }
    let SetExpr::Select(s) = &*q.body else {
        // A set operation or VALUES naming engine tables.
        return if mentions_engine(cx, &q.body)? {
            Err(not_on_engine("a set operation"))
        } else {
            Ok(None)
        };
    };
    let Some((def, db, name, alias)) = single_table(cx, &s.from)? else {
        return Ok(None);
    };
    // A UUID or address column is read as its text and sorts in its own
    // order: the planner's.
    if def
        .columns
        .iter()
        .any(|c| matches!(c.ty, table::ColType::Fbt(_)))
    {
        return Err(not_on_engine("a query of a UUID, INET4 or INET6 column"));
    }
    check_plain_select(s)?;
    if q.fetch.is_some() || !q.locks.is_empty() || q.for_clause.is_some() {
        return Err(not_on_engine("FETCH or a locking read"));
    }
    let mut c = compiler(cx, &def, name, alias);
    let mut out = Vec::new();
    for item in &s.projection {
        match item {
            SelectItem::Wildcard(_) => {
                for (i, col) in def.columns.iter().enumerate() {
                    // An invisible column isn't part of `*`.
                    if col.invisible {
                        continue;
                    }
                    c.read[i] = true;
                    out.push(OutCol {
                        col: i,
                        name: Bytes::from(col.name.clone()),
                        star: true,
                    });
                }
            }
            SelectItem::UnnamedExpr(e) | SelectItem::ExprWithAlias { expr: e, .. } => {
                let col = match c.compile(e) {
                    Ok(CExpr::Col(i)) => i,
                    Ok(_) => return Err(not_on_engine("an expression in the select list")),
                    Err(err) if err.protocol().mysql_errno == 1054 => {
                        let n = match e {
                            Expr::Identifier(i) => i.value.clone(),
                            Expr::CompoundIdentifier(p) => p
                                .iter()
                                .map(|i| i.value.as_str())
                                .collect::<Vec<_>>()
                                .join("."),
                            _ => String::new(),
                        };
                        return Err(super::expr::unknown_column(&n, "SELECT"));
                    }
                    Err(err) => return Err(err),
                };
                let name = match (item, e) {
                    (SelectItem::ExprWithAlias { alias, .. }, _) => alias.value.clone(),
                    (_, Expr::Identifier(i)) => i.value.clone(),
                    (_, Expr::CompoundIdentifier(p)) => {
                        p.last().map_or_else(String::new, |i| i.value.clone())
                    }
                    _ => return Err(not_on_engine("a select item")),
                };
                out.push(OutCol {
                    col,
                    name: Bytes::from(name),
                    star: false,
                });
            }
            _ => return Err(not_on_engine("a select item")),
        }
    }
    let filter = s.selection.as_ref().map(|w| c.compile(w)).transpose()?;
    let mut reverse = false;
    if let Some(ob) = &q.order_by {
        let OrderByKind::Expressions(es) = &ob.kind else {
            return Err(not_on_engine("ORDER BY ALL"));
        };
        // Only the primary key's order (a one-column key).
        match (es.as_slice(), def.pk.as_slice()) {
            ([o], [pc]) => {
                // A name this binder can't read (a select-list alias) is the
                // planner's to resolve, with its own errors (SE1356).
                let col = c
                    .compile(&o.expr)
                    .map_err(|_| not_on_engine("ORDER BY other than the primary key"))?;
                if !matches!(col, CExpr::Col(i) if i == *pc) || o.options.nulls_first.is_some() {
                    return Err(not_on_engine("ORDER BY other than the primary key"));
                }
                // The key's own direction counts: a `DESC` key holds the
                // largest value first.
                reverse = matches!(o.options.sort, Some(OrderBySort::Desc)) != def.pk_parts[0].desc;
            }
            _ => return Err(not_on_engine("ORDER BY other than the primary key")),
        }
    }
    let (limit, offset) = match &q.limit_clause {
        None => (None, 0),
        Some(LimitClause::LimitOffset {
            limit,
            offset,
            limit_by,
        }) => {
            if !limit_by.is_empty() {
                return Err(not_on_engine("LIMIT BY"));
            }
            (
                limit.as_ref().map(number).transpose()?,
                offset
                    .as_ref()
                    .map(|o| number(&o.value))
                    .transpose()?
                    .unwrap_or(0),
            )
        }
        Some(LimitClause::OffsetCommaLimit { offset, limit }) => {
            (Some(number(limit)?), number(offset)?)
        }
    };
    let n = def.columns.len();
    let ordered = q.order_by.is_some();
    let plan = finish(
        cx,
        c,
        Arc::clone(&def),
        db,
        name,
        alias,
        Op::Select { out },
        filter,
        reverse,
        limit,
        offset,
        vec![false; n],
    )?;
    Ok(plan.map(|mut p| {
        p.ordered = ordered;
        p
    }))
}

/// Whether a statement assigns a user variable inside an expression
/// (`@v := e`).
fn assigns_user_vars(stmt: &Statement) -> bool {
    use sqlparser::ast::{BinaryOperator, visit_expressions};
    let mut found = false;
    let _ = visit_expressions(stmt, |e| {
        if let Expr::BinaryOp {
            left,
            op: BinaryOperator::Assignment,
            ..
        } = e
            && matches!(&**left, Expr::Identifier(i) if i.value.starts_with('@'))
        {
            found = true;
            return std::ops::ControlFlow::Break(());
        }
        std::ops::ControlFlow::Continue(())
    });
    found
}

/// Whether a `SELECT` names a user variable (`@v`): the gateway writes
/// their values in before binding, unless the statement also assigns one.
fn reads_user_vars(s: &Select) -> bool {
    use sqlparser::ast::visit_expressions;
    let mut found = false;
    let _ = visit_expressions(s, |e| {
        if let Expr::Identifier(i) = e
            && i.value.starts_with('@')
            && !i.value.starts_with("@@")
        {
            found = true;
            return std::ops::ControlFlow::Break(());
        }
        std::ops::ControlFlow::Continue(())
    });
    found
}

fn check_plain_select(s: &Select) -> Result<()> {
    let grouped =
        !matches!(&s.group_by, GroupByExpr::Expressions(e, m) if e.is_empty() && m.is_empty());
    if s.distinct.is_some()
        || s.top.is_some()
        || s.into.is_some()
        || grouped
        || s.having.is_some()
        || s.qualify.is_some()
        || !s.lateral_views.is_empty()
        || s.prewhere.is_some()
        || !s.sort_by.is_empty()
        || !s.named_window.is_empty()
        // `SQL_CALC_FOUND_ROWS` counts past the `LIMIT`: the planner's.
        || s
            .select_modifiers
            .as_ref()
            .is_some_and(|m| m.sql_calc_found_rows)
        // User variables read or assigned per row: the planner's.
        || reads_user_vars(s)
    {
        return Err(not_on_engine("this SELECT form"));
    }
    Ok(())
}

/// Whether a set expression names an engine table anywhere at its top.
fn mentions_engine(cx: &BindCtx<'_>, e: &SetExpr) -> Result<bool> {
    Ok(match e {
        SetExpr::Select(s) => {
            for t in &s.from {
                for f in std::iter::once(&t.relation).chain(t.joins.iter().map(|j| &j.relation)) {
                    if let TableFactor::Table { name, .. } = f
                        && matches!(resolve(cx, name)?, Resolved::Engine(..))
                    {
                        return Ok(true);
                    }
                }
            }
            false
        }
        SetExpr::Query(q) => mentions_engine(cx, &q.body)?,
        SetExpr::SetOperation { left, right, .. } => {
            mentions_engine(cx, left)? || mentions_engine(cx, right)?
        }
        _ => false,
    })
}

/// `ON DUPLICATE KEY UPDATE`'s assignments, the statement's parameter
/// count after them, and how many times it wrote `VALUES(c)`.
type DupSets = (Vec<(usize, CExpr)>, usize, usize);

/// The assignments of `ON DUPLICATE KEY UPDATE` compiled over the row in
/// the way and then the new row: `VALUES(c)` reads the new row's `c`.
/// `params`: the statement's parameters before them; gives the count after.
fn dup_key_sets(
    cx: &BindCtx<'_>,
    def: &TableDef,
    name: &ObjectName,
    sets: &[sqlparser::ast::Assignment],
    params: usize,
) -> Result<DupSets> {
    use sqlparser::ast::visit_expressions_mut;
    let mut uses = 0;
    // The new row's columns follow the table's, under names no column has.
    let mut wide = def.clone();
    for col in &def.columns {
        let mut c = col.clone();
        c.name = format!("\u{1}{}", col.name);
        wide.columns.push(c);
    }
    let mut c = compiler(cx, &wide, name, None);
    c.params = params;
    let mut out = Vec::with_capacity(sets.len());
    for a in sets {
        let sqlparser::ast::AssignmentTarget::ColumnName(n) = &a.target else {
            return Err(not_on_engine("a tuple assignment"));
        };
        let parts = ident_parts(n).ok_or_else(|| not_on_engine("a column"))?;
        let Some(last) = parts.last() else {
            return Err(not_on_engine("a column"));
        };
        let ci = def
            .column(&last.value)
            .ok_or_else(|| super::expr::unknown_column(&last.value, "field list"))?;
        let mut e = a.value.clone();
        let mut bad = false;
        let _ = visit_expressions_mut(&mut e, |x| {
            // `VALUE(c)`: MariaDB's name, and what the MySQL port's row
            // alias (`new.c`) arrives as; not the deprecated spelling.
            let fname = match x {
                Expr::Function(f) => f.name.to_string(),
                _ => String::new(),
            };
            let value = fname.eq_ignore_ascii_case("VALUE");
            if let Expr::Function(f) = x
                && (value || fname.eq_ignore_ascii_case("VALUES"))
            {
                let arg = match &f.args {
                    sqlparser::ast::FunctionArguments::List(l) if l.args.len() == 1 => {
                        match &l.args[0] {
                            sqlparser::ast::FunctionArg::Unnamed(
                                sqlparser::ast::FunctionArgExpr::Expr(Expr::Identifier(i)),
                            ) => Some(i.value.clone()),
                            sqlparser::ast::FunctionArg::Unnamed(
                                sqlparser::ast::FunctionArgExpr::Expr(Expr::CompoundIdentifier(v)),
                            ) => v.last().map(|i| i.value.clone()),
                            _ => None,
                        }
                    }
                    _ => None,
                };
                match arg {
                    Some(col) => {
                        if !value {
                            uses += 1;
                        }
                        *x = Expr::Identifier(Ident::new(format!("\u{1}{col}")));
                    }
                    None => bad = true,
                }
            }
            std::ops::ControlFlow::<()>::Continue(())
        });
        if bad {
            return Err(not_on_engine("this use of VALUES()"));
        }
        let x = match c.compile(&e) {
            Ok(x) => x,
            // What the single-table compiler doesn't have (a function
            // call): the expression engine's, over the old and new rows.
            Err(err) if err.code() == Some(sprig_common::SprigCode::NotOnEngine) => {
                super::table::row_expr(&wide, &e).map_err(|_| err)?
            }
            Err(err) => return Err(err),
        };
        let mut x = x;
        super::expr::now_into_mut(&mut x, &def.columns[ci])?;
        let x = c.assigned(&e, x, &def.columns[ci]);
        out.push((ci, x));
    }
    Ok((out, c.params, uses))
}

/// MySQL's row alias (`INSERT ... VALUES (...) AS new [(m, ...)] ON
/// DUPLICATE KEY UPDATE c = new.c`): `ON DUPLICATE KEY UPDATE`'s
/// assignments with each reference to the new row (`new.c`, or a column
/// alias `m` written alone) made `new_row(column)`. `cols`: the column of
/// each value the statement gives. `None` without an alias or without
/// `ON DUPLICATE KEY UPDATE`.
///
/// # Errors
/// MySQL's: 1066 (the alias is the table's name), 1353 (not one column
/// alias per value), 1054 (`new.x` of a column the new row hasn't), 1052
/// (a name written alone that both the table and the new row have).
#[allow(clippy::too_many_lines)] // the alias checks, then one walk per assignment
pub(crate) fn row_alias_sets(
    def: &TableDef,
    ins: &sqlparser::ast::Insert,
    cols: &[usize],
    new_row: &dyn Fn(usize) -> Expr,
) -> Result<Option<Vec<sqlparser::ast::Assignment>>> {
    use sqlparser::ast::visit_expressions_mut;
    use std::ops::ControlFlow;
    let Some(al) = &ins.insert_alias else {
        return Ok(None);
    };
    let [ObjectNamePart::Identifier(alias)] = al.row_alias.0.as_slice() else {
        return Err(not_on_engine("this row alias"));
    };
    let alias = alias.value.as_str();
    let written = match &ins.table {
        TableObject::TableName(n) => ident_parts(n).and_then(|p| p.last().map(|i| i.value.clone())),
        _ => None,
    };
    if alias == def.name || written.as_deref() == Some(alias) {
        return Err(SprigError::standard(
            1066,
            *b"42000",
            format!("Not unique table/alias: '{alias}'"),
        ));
    }
    // The new row's columns, by the names the statement gives them.
    let names: Vec<(String, usize)> = match &al.col_aliases {
        Some(v) if !v.is_empty() => {
            if v.len() != cols.len() {
                return Err(SprigError::standard(
                    1353,
                    *b"HY000",
                    "In definition of view, derived table or common table expression, SELECT \
                     list and column names list have different column counts",
                ));
            }
            v.iter()
                .zip(cols)
                .map(|(i, &c)| (i.value.clone(), c))
                .collect()
        }
        _ => cols
            .iter()
            .map(|&c| (def.columns[c].name.clone(), c))
            .collect(),
    };
    let find = |n: &str| {
        names
            .iter()
            .find(|(x, _)| x.eq_ignore_ascii_case(n))
            .map(|(_, c)| *c)
    };
    let Some(sqlparser::ast::OnInsert::DuplicateKeyUpdate(sets)) = &ins.on else {
        return Ok(None);
    };
    let mut out = sets.clone();
    for a in &mut out {
        // `VALUES(c)` keeps reading the table's column names: set aside
        // first, put back after.
        let mut kept: Vec<Expr> = Vec::new();
        let _ = visit_expressions_mut(&mut a.value, |x| {
            if let Expr::Function(f) = x
                && f.name.to_string().eq_ignore_ascii_case("VALUES")
            {
                let mark = Expr::Identifier(Ident::new(format!("\u{2}{}", kept.len())));
                kept.push(std::mem::replace(x, mark));
            }
            ControlFlow::<()>::Continue(())
        });
        let mut err = None;
        let _ = visit_expressions_mut(&mut a.value, |x| {
            match x {
                Expr::Identifier(i) if !i.value.starts_with('\u{2}') => {
                    if let Some(c) = find(&i.value) {
                        if def.column(&i.value).is_some() {
                            err = Some(SprigError::standard(
                                1052,
                                *b"23000",
                                format!("Column '{}' in field list is ambiguous", i.value),
                            ));
                            return ControlFlow::Break(());
                        }
                        *x = new_row(c);
                    }
                }
                Expr::CompoundIdentifier(v)
                    if v.len() == 2 && v[0].value.eq_ignore_ascii_case(alias) =>
                {
                    // Aliases compare case-sensitively: `N.a` after `AS n`
                    // names no table.
                    if v[0].value != alias {
                        err = Some(SprigError::standard(
                            1054,
                            *b"42S22",
                            format!(
                                "Unknown column '{}.{}' in 'field list'",
                                v[0].value, v[1].value
                            ),
                        ));
                        return ControlFlow::Break(());
                    }
                    let Some(c) = find(&v[1].value) else {
                        err = Some(SprigError::standard(
                            1054,
                            *b"42S22",
                            format!("Unknown column '{alias}.{}' in 'field list'", v[1].value),
                        ));
                        return ControlFlow::Break(());
                    };
                    *x = new_row(c);
                }
                _ => {}
            }
            ControlFlow::Continue(())
        });
        if let Some(e) = err {
            return Err(e);
        }
        if !kept.is_empty() {
            let _ = visit_expressions_mut(&mut a.value, |x| {
                if let Expr::Identifier(i) = x
                    && let Some(k) = i.value.strip_prefix('\u{2}')
                    && let Ok(k) = k.parse::<usize>()
                    && let Some(e) = kept.get(k)
                {
                    *x = e.clone();
                }
                ControlFlow::<()>::Continue(())
            });
        }
    }
    Ok(Some(out))
}

/// MySQL's errors for an `INSERT`'s row alias (see [`row_alias_sets`]),
/// checked on the client's text: the MySQL port hands the engine the
/// statement with the alias already written as `VALUE(c)`.
///
/// # Errors
/// As [`row_alias_sets`].
pub(crate) fn check_row_alias(cx: &BindCtx<'_>, ins: &sqlparser::ast::Insert) -> Result<()> {
    if ins.insert_alias.is_none() {
        return Ok(());
    }
    let TableObject::TableName(name) = &ins.table else {
        return Ok(());
    };
    let Resolved::Engine(def, _) = resolve(cx, name)? else {
        return Ok(());
    };
    let listed: Vec<&ObjectName> = if ins.assignments.is_empty() {
        ins.columns.iter().collect()
    } else {
        ins.assignments
            .iter()
            .filter_map(|a| match &a.target {
                sqlparser::ast::AssignmentTarget::ColumnName(n) => Some(n),
                sqlparser::ast::AssignmentTarget::Tuple(_) => None,
            })
            .collect()
    };
    let cols: Vec<usize> = if listed.is_empty() {
        (0..def.columns.len())
            .filter(|&i| !def.columns[i].invisible)
            .collect()
    } else {
        listed
            .iter()
            .filter_map(|n| ident_parts(n)?.last().and_then(|i| def.column(&i.value)))
            .collect()
    };
    row_alias_sets(&def, ins, &cols, &|_| Expr::Value(SqlValue::Null.into())).map(|_| ())
}

/// Whether `ins` is `INSERT ... SELECT` (a query as its rows).
pub(crate) fn insert_select(ins: &sqlparser::ast::Insert) -> bool {
    ins.assignments.is_empty()
        && ins
            .source
            .as_ref()
            .is_some_and(|q| !matches!(&*q.body, SetExpr::Values(_)))
}

/// `INSERT ... SELECT` into an engine table: the insert of `rows`, the
/// rows the query (of `width` columns) gave. `None` when the table isn't
/// an engine table.
///
/// # Errors
/// As for an `INSERT ... VALUES`; 1136 when the query's columns don't
/// match the insert's.
pub(crate) fn bind_insert_rows(
    cx: &BindCtx<'_>,
    ins: &sqlparser::ast::Insert,
    rows: &[Vec<super::row::Datum>],
    width: usize,
) -> Result<Option<Plan>> {
    bind_insert(cx, ins, Some((rows, width)))
}

/// `INSERT INTO t (c1, ...) SELECT ... FROM <one table or derived table>
/// a ON DUPLICATE KEY UPDATE ... a.x ...`: both servers read `a.x` as the
/// value the row being inserted got from the query's column `x`. Each
/// such reference becomes that new-row column (as a row alias's do); the
/// query's select list must name `x` as a plain column (or `*` over a
/// derived table whose columns are named). `None` when nothing is
/// rewritten (SE1368).
fn query_column_sets(
    ins: &sqlparser::ast::Insert,
    def: &TableDef,
    cols: &[usize],
    sets: &[sqlparser::ast::Assignment],
) -> Option<Vec<sqlparser::ast::Assignment>> {
    use sqlparser::ast::visit_expressions_mut;
    use std::ops::ControlFlow;
    let q = ins.source.as_ref()?;
    let SetExpr::Select(s) = &*q.body else {
        return None;
    };
    let [twj] = s.from.as_slice() else {
        return None;
    };
    if !twj.joins.is_empty() {
        return None;
    }
    let last = |e: &Expr| -> Option<String> {
        match e {
            Expr::Identifier(i) => Some(i.value.to_lowercase()),
            Expr::CompoundIdentifier(p) => p.last().map(|i| i.value.to_lowercase()),
            _ => None,
        }
    };
    let (alias, inner): (String, Option<Vec<String>>) = match &twj.relation {
        TableFactor::Derived {
            subquery,
            alias: Some(a),
            ..
        } => {
            let names = if a.columns.is_empty() {
                let SetExpr::Select(d) = &*subquery.body else {
                    return None;
                };
                d.projection
                    .iter()
                    .map(|it| match it {
                        SelectItem::ExprWithAlias { alias, .. } => Some(alias.value.to_lowercase()),
                        SelectItem::UnnamedExpr(e) => last(e),
                        _ => None,
                    })
                    .collect::<Option<Vec<_>>>()?
            } else {
                a.columns
                    .iter()
                    .map(|c| c.name.value.to_lowercase())
                    .collect()
            };
            (a.name.value.to_lowercase(), Some(names))
        }
        TableFactor::Table { name, alias, .. } => {
            let n = match alias {
                Some(a) => a.name.value.to_lowercase(),
                None => ident_parts(name)?.last()?.value.to_lowercase(),
            };
            (n, None)
        }
        _ => return None,
    };
    let mut outs: Vec<Option<String>> = Vec::new();
    for it in &s.projection {
        match it {
            SelectItem::Wildcard(_) => outs.extend(inner.clone()?.into_iter().map(Some)),
            SelectItem::UnnamedExpr(e) | SelectItem::ExprWithAlias { expr: e, .. } => {
                let own = match e {
                    Expr::Identifier(_) => true,
                    Expr::CompoundIdentifier(p) => {
                        p.len() == 2 && p[0].value.eq_ignore_ascii_case(&alias)
                    }
                    _ => false,
                };
                outs.push(if own { last(e) } else { None });
            }
            _ => return None,
        }
    }
    if outs.len() != cols.len() {
        return None;
    }
    let mut out = sets.to_vec();
    let mut changed = false;
    let mut unknown = false;
    for a in &mut out {
        let _ = visit_expressions_mut(&mut a.value, |x| {
            if let Expr::CompoundIdentifier(p) = x
                && p.len() == 2
                && p[0].value.eq_ignore_ascii_case(&alias)
            {
                let c = p[1].value.to_lowercase();
                match outs.iter().position(|o| o.as_deref() == Some(c.as_str())) {
                    Some(i) => {
                        *x = Expr::Identifier(Ident::new(format!(
                            "\u{1}{}",
                            def.columns[cols[i]].name
                        )));
                        changed = true;
                    }
                    None => unknown = true,
                }
            }
            ControlFlow::<()>::Continue(())
        });
    }
    (changed && !unknown).then_some(out)
}

/// `INSERT ... SELECT`: marks the byte strings of the query's columns
/// with how a number column stores them (`how`, by position, SE1312): a
/// byte string column, `_binary '..'`, MariaDB's `X'..'`, a union's or a
/// derived table's column and (on MySQL) a function's result as their
/// text's number.
pub(crate) fn mark_binary_text(p: &mut Plan, how: impl Fn(usize) -> super::expr::BytesAs) {
    let def = Arc::clone(&p.table);
    let Op::Insert { cols, rows, .. } = &mut p.op else {
        return;
    };
    for row in rows {
        for (pos, x) in row.iter_mut().enumerate() {
            let numbers = cols
                .get(pos)
                .and_then(|ci| def.columns.get(*ci))
                .is_some_and(super::expr::reads_numbers);
            if let Some(v @ CExpr::Lit(super::row::Datum::Bytes(_))) = x
                && numbers
            {
                let how = how(pos);
                if how != super::expr::BytesAs::Number {
                    let lit = std::mem::replace(v, CExpr::Lit(super::row::Datum::Null));
                    *v = CExpr::Binary(Box::new(lit), how);
                }
            }
        }
    }
}

/// MariaDB's `RETURNING` list of an `INSERT` (SE1564): columns of the
/// table (`*`, `t.*`, `c`, `t.c`, `c AS x`); an expression is refused.
fn returning_cols(def: &TableDef, items: &[SelectItem]) -> Result<Vec<OutCol>> {
    let mut out = Vec::new();
    let col = |e: &Expr| -> Result<usize> {
        let name = match e {
            Expr::Identifier(i) => i,
            Expr::CompoundIdentifier(p) if !p.is_empty() => &p[p.len() - 1],
            _ => return Err(not_on_engine("INSERT ... RETURNING with an expression")),
        };
        def.column(&name.value)
            .ok_or_else(|| super::expr::unknown_column(&name.value, "RETURNING"))
    };
    for it in items {
        match it {
            SelectItem::Wildcard(_) | SelectItem::QualifiedWildcard(..) => {
                for (ci, c) in def.columns.iter().enumerate() {
                    if !c.invisible {
                        out.push(OutCol {
                            col: ci,
                            name: Bytes::from(c.name.clone()),
                            star: true,
                        });
                    }
                }
            }
            SelectItem::UnnamedExpr(e) => {
                let ci = col(e)?;
                let name = match e {
                    Expr::Identifier(i) => i.value.clone(),
                    Expr::CompoundIdentifier(p) => p[p.len() - 1].value.clone(),
                    _ => def.columns[ci].name.clone(),
                };
                out.push(OutCol {
                    col: ci,
                    name: Bytes::from(name),
                    star: false,
                });
            }
            SelectItem::ExprWithAlias { expr, alias } => out.push(OutCol {
                col: col(expr)?,
                name: Bytes::from(alias.value.clone()),
                star: false,
            }),
            SelectItem::ExprWithAliases { .. } => {
                return Err(not_on_engine("this RETURNING list"));
            }
        }
    }
    Ok(out)
}

#[allow(clippy::too_many_lines)] // the forms, the columns, the rows
fn bind_insert(
    cx: &BindCtx<'_>,
    ins: &sqlparser::ast::Insert,
    supplied: Option<(&[Vec<super::row::Datum>], usize)>,
) -> Result<Option<Plan>> {
    let TableObject::TableName(name) = &ins.table else {
        return Ok(None);
    };
    let (def, db) = match resolve(cx, name)? {
        Resolved::Elsewhere => {
            // `INSERT INTO other SELECT ... FROM engine_table`.
            if let Some(src) = &ins.source
                && mentions_engine(cx, &src.body)?
            {
                return Err(not_on_engine("INSERT ... SELECT"));
            }
            return Ok(None);
        }
        Resolved::Engine(def, db) => (def, db),
    };
    if ins.partitioned.is_some() || (ins.ignore && ins.on.is_some()) {
        return Err(not_on_engine("this INSERT form"));
    }
    if ins.returning.is_some() && ins.on.is_some() {
        return Err(not_on_engine(
            "INSERT ... ON DUPLICATE KEY UPDATE ... RETURNING",
        ));
    }
    let returning = match &ins.returning {
        None => Vec::new(),
        Some(items) => returning_cols(&def, items)?,
    };
    let dup_sets = match &ins.on {
        None => None,
        Some(sqlparser::ast::OnInsert::DuplicateKeyUpdate(sets)) => Some(sets),
        Some(_) => return Err(not_on_engine("this INSERT form")),
    };
    // `INSERT ... SET c = v, ...`: one row of those columns.
    let set_form: Option<(Vec<ObjectName>, Vec<Expr>)> = if ins.assignments.is_empty() {
        None
    } else {
        let mut names = Vec::new();
        let mut row = Vec::new();
        for a in &ins.assignments {
            let sqlparser::ast::AssignmentTarget::ColumnName(n) = &a.target else {
                return Err(not_on_engine("a tuple assignment"));
            };
            names.push(n.clone());
            row.push(a.value.clone());
        }
        Some((names, row))
    };
    let rows_in: Vec<&[Expr]> = match (&set_form, &ins.source) {
        _ if supplied.is_some() => Vec::new(),
        (Some((_, row)), None) => vec![row.as_slice()],
        (None, Some(src)) => {
            let SetExpr::Values(values) = &*src.body else {
                return Err(not_on_engine("INSERT ... SELECT"));
            };
            values.rows.iter().map(|r| r.content.as_slice()).collect()
        }
        _ => return Err(not_on_engine("INSERT without VALUES")),
    };
    let listed: &[ObjectName] = match &set_form {
        Some((names, _)) => names,
        None => &ins.columns,
    };
    let cols: Vec<usize> = if listed.is_empty() && rows_in.first().is_some_and(|r| r.is_empty()) {
        // `VALUES ()` without a column list: no column is given, every
        // row is the defaults (the first row decides, as both servers do:
        // a later row with values is 1136 at its number).
        Vec::new()
    } else if listed.is_empty() {
        // Without a column list, the visible columns in order.
        (0..def.columns.len())
            .filter(|&i| !def.columns[i].invisible)
            .collect()
    } else {
        let mut v = Vec::with_capacity(listed.len());
        for n in listed {
            let parts = ident_parts(n).ok_or_else(|| not_on_engine("a column"))?;
            let Some(last) = parts.last() else {
                return Err(not_on_engine("a column"));
            };
            let ci = def
                .column(&last.value)
                .ok_or_else(|| super::expr::unknown_column(&last.value, "INSERT INTO"))?;
            v.push(ci);
        }
        v
    };
    let mut c = compiler(cx, &def, name, None);
    let mut rows = Vec::with_capacity(rows_in.len());
    // The query's rows, as constants assigned like VALUES' (the servers
    // check the column count before any row).
    if let Some((given, width)) = supplied {
        if width != cols.len() {
            return Err(SprigError::standard(
                1136,
                *b"21S01",
                "Column count doesn't match value count at row 1",
            ));
        }
        rows = given
            .iter()
            .map(|r| r.iter().map(|d| Some(CExpr::Lit(d.clone()))).collect())
            .collect();
    }
    for (ri, r) in rows_in.iter().enumerate() {
        if r.len() != cols.len() {
            return Err(SprigError::standard(
                1136,
                *b"21S01",
                format!("Column count doesn't match value count at row {}", ri + 1),
            ));
        }
        let mut row = Vec::with_capacity(cols.len());
        for e in *r {
            if let Expr::Identifier(i) = e
                && i.quote_style.is_none()
                && i.value.eq_ignore_ascii_case("DEFAULT")
            {
                row.push(None);
                continue;
            }
            let x = match c.compile(e) {
                Ok(x) => x,
                // A value the single-table compiler doesn't have (date
                // arithmetic, a function call): the expression engine's,
                // when it reads no column.
                Err(err) if err.code() == Some(sprig_common::SprigCode::NotOnEngine) => {
                    super::table::value_expr(&def, e, &|s, n| super::sequence::resolve(cx, s, n))
                        .map_err(|_| err)?
                }
                Err(err) => return Err(err),
            };
            if !constant(&x) {
                return Err(not_on_engine("a column reference in VALUES"));
            }
            let mut x = x;
            let col = &def.columns[cols[row.len()]];
            super::expr::now_into_mut(&mut x, col)?;
            c.hint(&x, col.ty);
            let x = c.assigned(e, x, col);
            row.push(Some(x));
        }
        rows.push(row);
    }
    let mut written = vec![false; def.columns.len()];
    for &ci in &cols {
        written[ci] = true;
    }
    // MySQL's row alias: its references made the new row's columns.
    let aliased = row_alias_sets(&def, ins, &cols, &|ci| {
        Expr::Identifier(Ident::new(format!("\u{1}{}", def.columns[ci].name)))
    })?;
    // `INSERT ... SELECT ... FROM (...) a ON DUPLICATE KEY UPDATE c =
    // a.x`: the query's columns are the new row's (SE1368).
    let from_query = match (&aliased, dup_sets, supplied) {
        (None, Some(sets), Some(_)) => query_column_sets(ins, &def, &cols, sets),
        _ => None,
    };
    let dup_sets = match (&aliased, &from_query) {
        (Some(sets), _) | (None, Some(sets)) => Some(sets),
        (None, None) => dup_sets,
    };
    let on_dup = match dup_sets {
        Some(sets) => {
            let (sets, params, uses) = dup_key_sets(cx, &def, name, sets, c.params)?;
            c.params = params;
            for (ci, _) in &sets {
                written[*ci] = true;
            }
            OnDup::Update(sets, uses)
        }
        None if ins.replace_into => OnDup::Replace,
        None if ins.ignore => OnDup::Ignore,
        None => OnDup::Error,
    };
    finish(
        cx,
        c,
        Arc::clone(&def),
        db,
        name,
        None,
        Op::Insert {
            cols,
            rows,
            on_dup,
            returning,
        },
        None,
        false,
        None,
        0,
        written,
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn physical_schema_names_resolve_to_the_tenants_databases() {
        let t = TenantId(61_306_000_001);
        assert_eq!(physical_db(t, "t61306000001_d3_g4_s5"), Some(DbId(3)));
        assert_eq!(physical_db(t, "t61306000002_d3_g4_s5"), None);
        assert_eq!(physical_db(t, "shop"), None);
    }

    #[test]
    fn a_set_values_unknown_column_is_in_select() {
        let e = super::in_set_value(super::super::expr::unknown_column("nosuch", "WHERE"));
        assert_eq!(e.message, "Unknown column 'nosuch' in 'SELECT'");
        let other = super::in_set_value(super::super::expr::unknown_column("x", "SET"));
        assert_eq!(other.message, "Unknown column 'x' in 'SET'");
    }
}
