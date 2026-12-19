//! Name resolution: from the parser's tree to query blocks whose
//! expressions are bound to row slots.
//!
//! A block's `FROM` items get consecutive slots in the order they are
//! written; every expression of the block reads those slots, and the
//! planner maps them to positions in the joined row once it has chosen a
//! join order. An aggregate is lifted out of the expression it appears in
//! and read back through a slot of its own, numbered from [`AGG_BASE`].

use std::cell::{Cell, RefCell};
use std::rc::Rc;
use std::sync::Arc;

use sprig_engine::keys::collation::Collation;
use sprig_engine::row::Value;
use sprig_exec::ops::{AggKind, Aggregate, Row, RowSource};
use sprig_exec::{BinOp, CastTarget, ColumnRef, Expr, ExprType, Result, SqlError, Truth, compile};
use sqlparser::ast::{self, BinaryOperator, UnaryOperator, Value as SqlValue};

use crate::catalog::TableDef;
use crate::dependent::{DepKind, DepSpec, Recording};
use crate::exprs::{self, slot_ref, slot_type};
use crate::plan::Cx;

/// The first slot number of window function results.
pub(crate) const WIN_BASE: usize = 1 << 21;
/// The first slot number of scalar subqueries computed per row.
pub(crate) const SUBQ_BASE: usize = 1 << 22;
/// The first slot number of aggregate results.
pub(crate) const AGG_BASE: usize = 1 << 24;
/// Added to a slot of an enclosing block when a subquery reads it.
pub(crate) const OUTER_BASE: usize = 1 << 28;

/// The clause a name appears in, for error texts.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Clause {
    Select,
    Where,
    On,
    GroupBy,
    Having,
    OrderBy,
}

impl Clause {
    fn name(self, maria: bool) -> &'static str {
        match (self, maria) {
            (Clause::Select, true) => "SELECT",
            (Clause::Where, true) => "WHERE",
            (Clause::On, true) => "ON",
            (Clause::GroupBy, true) => "GROUP BY",
            (Clause::Having, true) => "HAVING",
            (Clause::OrderBy, true) => "ORDER BY",
            (Clause::Select, false) => "field list",
            (Clause::Where, false) => "where clause",
            (Clause::On, false) => "on clause",
            (Clause::GroupBy, false) => "group statement",
            (Clause::Having, false) => "having clause",
            (Clause::OrderBy, false) => "order clause",
        }
    }
}

pub(crate) fn unknown_column(name: &str, clause: Clause, maria: bool) -> SqlError {
    SqlError::new(
        1054,
        "42S22",
        format!("Unknown column '{name}' in '{}'", clause.name(maria)),
    )
}

fn ambiguous(name: &str, clause: Clause, maria: bool) -> SqlError {
    SqlError::new(
        1052,
        "23000",
        format!("Column '{name}' in {} is ambiguous", clause.name(maria)),
    )
}

pub(crate) fn unsupported(what: &str) -> SqlError {
    SqlError::unsupported(what)
}

/// The rows of a derived table: its query is planned when the block
/// around it is (so that the block's conditions on it can move into it),
/// and run once, when the rows are first read.
pub(crate) struct Derived {
    block: RefCell<Option<Block>>,
    /// A query that isn't one `SELECT` (a set operation, or one with its
    /// own `ORDER BY ... LIMIT` over a set operation), resolved but not
    /// planned yet.
    query: RefCell<Option<crate::pushdown::LazyQuery>>,
    source: RefCell<Option<Box<dyn RowSource>>>,
    rows: RefCell<Option<Rc<Vec<Row>>>>,
    /// Another reference to the same common table expression whose rows
    /// this one reads: the expression is computed once for both.
    shared: RefCell<Option<Rc<Derived>>>,
    /// The common table expression this derived table is a reference to.
    cte: RefCell<Option<Rc<crate::recursive::CteDef>>>,
    /// A later reference to a common table expression, not resolved yet:
    /// it is resolved only when it must be planned on its own.
    deferred: RefCell<Option<Deferred>>,
    /// The column types.
    pub(crate) types: Vec<ExprType>,
    /// The planner's guess of the row count.
    pub(crate) est_rows: Cell<f64>,
}

impl Derived {
    fn with(
        block: Option<Block>,
        query: Option<crate::pushdown::LazyQuery>,
        source: Option<Box<dyn RowSource>>,
        types: Vec<ExprType>,
        est_rows: f64,
    ) -> Rc<Self> {
        Rc::new(Self {
            block: RefCell::new(block),
            query: RefCell::new(query),
            source: RefCell::new(source),
            rows: RefCell::new(None),
            shared: RefCell::new(None),
            cte: RefCell::new(None),
            deferred: RefCell::new(None),
            types,
            est_rows: Cell::new(est_rows),
        })
    }

    /// A derived table whose query is already planned.
    pub(crate) fn new(source: Box<dyn RowSource>, est_rows: f64) -> Rc<Self> {
        let types = source.types();
        Self::with(None, None, Some(source), types, est_rows)
    }

    /// A derived table whose query is resolved but not planned yet.
    pub(crate) fn lazy(block: Block, types: Vec<ExprType>) -> Rc<Self> {
        Self::with(Some(block), None, None, types, 1000.0)
    }

    /// A derived table whose query (not one `SELECT`) is resolved but not
    /// planned yet.
    pub(crate) fn lazy_query(query: crate::pushdown::LazyQuery, types: Vec<ExprType>) -> Rc<Self> {
        Self::with(None, Some(query), None, types, 1000.0)
    }

    /// A reference to a common table expression to be resolved when it
    /// is planned, with the column types its first reference had.
    pub(crate) fn deferred(d: Deferred, types: Vec<ExprType>) -> Rc<Self> {
        let out = Self::with(None, None, None, types, 1000.0);
        *out.deferred.borrow_mut() = Some(d);
        out
    }

    /// The reference still to be resolved, if any.
    pub(crate) fn take_deferred(&self) -> Option<Deferred> {
        self.deferred.borrow_mut().take()
    }

    /// Takes over `other`'s query still to be planned (`other` is this
    /// reference, resolved now).
    pub(crate) fn adopt(&self, other: &Derived) {
        *self.block.borrow_mut() = other.block.borrow_mut().take();
        *self.query.borrow_mut() = other.query.borrow_mut().take();
    }

    /// The query, if it is still to be planned.
    pub(crate) fn take_block(&self) -> Option<Block> {
        self.block.borrow_mut().take()
    }

    /// The query that isn't one `SELECT`, if it is still to be planned.
    pub(crate) fn take_query(&self) -> Option<crate::pushdown::LazyQuery> {
        self.query.borrow_mut().take()
    }

    /// Whether the query is still to be planned.
    pub(crate) fn pending(&self) -> bool {
        self.block.borrow().is_some()
            || self.query.borrow().is_some()
            || self.deferred.borrow().is_some()
    }

    /// Changes the query while it is still to be planned (one `SELECT`).
    pub(crate) fn with_block(&self, f: impl FnOnce(&mut Block)) {
        if let Some(b) = self.block.borrow_mut().as_mut() {
            f(b);
        }
    }

    /// Marks the derived table as a reference to `cte`.
    pub(crate) fn set_cte(&self, cte: Rc<crate::recursive::CteDef>) {
        *self.cte.borrow_mut() = Some(cte);
    }

    /// The common table expression this is a reference to.
    pub(crate) fn cte(&self) -> Option<Rc<crate::recursive::CteDef>> {
        self.cte.borrow().clone()
    }

    /// Reads `other`'s rows instead of planning its own query: both are
    /// references to the same expression under the same conditions.
    pub(crate) fn share(&self, other: &Rc<Derived>) {
        self.block.borrow_mut().take();
        self.query.borrow_mut().take();
        self.deferred.borrow_mut().take();
        self.est_rows.set(other.est_rows.get());
        *self.shared.borrow_mut() = Some(other.clone());
    }

    /// Hands over the planned query.
    pub(crate) fn set_source(&self, source: Box<dyn RowSource>, est_rows: f64) {
        *self.source.borrow_mut() = Some(source);
        self.est_rows.set(est_rows);
    }

    /// The rows, running the derived query on the first call.
    pub(crate) fn rows(&self, ctx: &mut sprig_exec::Ctx<'_>) -> Result<Rc<Vec<Row>>> {
        let shared = self.shared.borrow().clone();
        if let Some(other) = shared {
            return other.rows(ctx);
        }
        if let Some(rows) = self.rows.borrow().as_ref() {
            return Ok(rows.clone());
        }
        let mut out = Vec::new();
        if let Some(mut source) = self.source.borrow_mut().take() {
            while let Some(row) = source.next(ctx)? {
                out.push(row);
            }
        } else {
            return Err(SqlError::new(
                1105,
                "HY000",
                "a derived table was read before it was planned",
            ));
        }
        let rows = Rc::new(out);
        *self.rows.borrow_mut() = Some(rows.clone());
        Ok(rows)
    }
}

/// A reference to a common table expression whose resolving waits: the
/// expression, the expressions in scope where it was defined, the column
/// names the reference gives, and whether it is a left join's inner side.
pub(crate) struct Deferred {
    pub(crate) def: Rc<crate::recursive::CteDef>,
    pub(crate) ctes: Vec<Rc<crate::recursive::CteDef>>,
    pub(crate) columns: Vec<String>,
    pub(crate) alias: String,
    pub(crate) inner: bool,
}

/// What a `FROM` item reads.
#[derive(Clone)]
pub(crate) enum RelKind {
    /// A stored table.
    Table(Arc<TableDef>),
    /// The result of a query, held in memory.
    Derived(Rc<Derived>),
    /// `JSON_TABLE(...)`: rows made from a document, again for each row of
    /// the items it reads.
    JsonTable(Rc<crate::jsontable::JtRel>),
    /// A `LATERAL` derived table that reads earlier items: its rows made
    /// again for each row of the items it reads.
    Lateral(Rc<crate::lateral::LateralRel>),
}

/// A column a `FROM` item shows under a name.
#[derive(Debug, Clone)]
pub(crate) struct RelCol {
    pub(crate) name: String,
    /// What a reference to the column reads: a slot of the item's row, or
    /// (for a derived table merged into its block) an expression over the
    /// underlying table's slots.
    pub(crate) expr: Expr,
}

/// One `FROM` item of a block.
#[derive(Clone)]
pub(crate) struct Rel {
    /// The name the item is referred to by.
    pub(crate) alias: String,
    /// The name `EXPLAIN` shows: the table's own alias when the item is
    /// a derived table merged into its block.
    pub(crate) shown: String,
    /// The database and table name, for a stored table named directly.
    pub(crate) qualified: Option<(String, String)>,
    pub(crate) kind: RelKind,
    /// The named columns.
    pub(crate) cols: Vec<RelCol>,
    /// The first slot of the item's row.
    pub(crate) base: usize,
    /// How many slots the item's row has.
    pub(crate) width: usize,
    /// The `ON` condition's parts, when the item is the inner side of a
    /// left join.
    pub(crate) outer_on: Option<Vec<Expr>>,
    /// A `FROM` item of the join's other side: the left join keeps that
    /// side's rows, so this item is never read before it.
    pub(crate) outer_dep: Option<usize>,
    /// Conditions that came with the item: the `WHERE` of a derived
    /// table that was merged into this block.
    pub(crate) pending: Vec<Expr>,
    /// Whether `*` leaves the item out (a subquery turned into a join).
    pub(crate) hidden: bool,
    /// A join in parentheses held as one item (see [`crate::nested`]):
    /// each member's name, its database and table when it is a stored
    /// table, and its columns among the item's.
    pub(crate) subs: Vec<SubRel>,
    /// The query block number shown by `EXPLAIN` for a derived table.
    pub(crate) derived_id: Option<usize>,
}

/// A member of a join in parentheses held as one `FROM` item.
#[derive(Debug, Clone)]
pub(crate) struct SubRel {
    pub(crate) alias: String,
    pub(crate) qualified: Option<(String, String)>,
    pub(crate) cols: std::ops::Range<usize>,
}

impl Rel {
    /// The columns a qualified name `table.col` reaches in this item: all
    /// of them when the item is named `table`, a member's when one is.
    pub(crate) fn named(
        &self,
        schema: Option<&str>,
        table: &str,
    ) -> Option<std::ops::Range<usize>> {
        let db_ok = |q: &Option<(String, String)>| {
            schema.is_none_or(|s| q.as_ref().is_some_and(|(db, _)| db.eq_ignore_ascii_case(s)))
        };
        if self.hidden {
            return None;
        }
        if self.subs.is_empty() {
            return (self.alias.eq_ignore_ascii_case(table) && db_ok(&self.qualified))
                .then_some(0..self.cols.len());
        }
        self.subs
            .iter()
            .find(|m| m.alias.eq_ignore_ascii_case(table) && db_ok(&m.qualified))
            .map(|m| m.cols.clone())
    }

    /// Every name the item answers to (a nested join's members' names).
    pub(crate) fn names(&self) -> Vec<&str> {
        if self.subs.is_empty() {
            vec![self.alias.as_str()]
        } else {
            self.subs.iter().map(|m| m.alias.as_str()).collect()
        }
    }
}

/// A column an unqualified name can reach: `rel`'s column `col`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct StarCol {
    pub(crate) rel: usize,
    pub(crate) col: usize,
}

/// One aggregate of a block.
#[derive(Debug, Clone)]
pub(crate) struct AggSpec {
    pub(crate) kind: AggKind,
    pub(crate) arg: Option<Expr>,
    /// `COUNT(DISTINCT a, b, ...)`: the arguments after the first (SE1361).
    pub(crate) more: Vec<Expr>,
    pub(crate) distinct: bool,
    pub(crate) separator: Option<Vec<u8>>,
    /// `GROUP_CONCAT(... ORDER BY ...)`: the keys and whether each descends.
    pub(crate) order: Vec<(Expr, bool)>,
    /// `GROUP_CONCAT(... LIMIT [offset,] count)` (MariaDB).
    pub(crate) limit: Option<(u64, u64)>,
    pub(crate) ty: ExprType,
}

/// One select-list item.
#[derive(Debug, Clone)]
pub(crate) struct Item {
    pub(crate) name: String,
    pub(crate) expr: Expr,
    /// Whether the item was written with `AS` (or is a bare column), so
    /// that other clauses can name it.
    pub(crate) alias: Option<String>,
}

/// A subquery predicate at the top level of `WHERE`: rows of the block
/// are kept when the subquery has (or, for `anti`, hasn't) a matching row.
pub(crate) struct SemiJoin {
    /// The subquery's rows.
    pub(crate) inner: Rc<Derived>,
    /// Pairs of an expression of this block and a column of the subquery
    /// that must be equal.
    pub(crate) keys: Vec<(Expr, usize)>,
    /// `NOT EXISTS`.
    pub(crate) anti: bool,
    /// The query block number shown by `EXPLAIN`.
    pub(crate) id: usize,
    /// The subquery, when it is one stored table with conditions: it can
    /// then be probed by key for each outer row.
    pub(crate) simple: Option<SimpleInner>,
    /// Where its conjunct stood among the block's conditions
    /// ([`Block::filters`]' positions): conditions written after it are
    /// checked after it (SE1762).
    pub(crate) at: usize,
}

/// A subquery over one stored table.
pub(crate) struct SimpleInner {
    pub(crate) table: Arc<TableDef>,
    pub(crate) alias: String,
    /// The subquery's select list, over the table's row.
    pub(crate) items: Vec<Expr>,
    /// Its conditions, over the table's row.
    pub(crate) filters: Vec<Expr>,
}

/// A scalar subquery that reads its outer block through equalities: for
/// each outer row, the value of one expression over the matching rows of
/// one table.
pub(crate) struct Apply {
    /// The subquery's table (`None` for a dependent subquery).
    pub(crate) rel: Option<Rel>,
    /// Pairs of an outer expression and an expression over the table
    /// that must be equal.
    pub(crate) keys: Vec<(Expr, Expr)>,
    /// The subquery's own conditions on the table.
    pub(crate) filters: Vec<Expr>,
    /// Its aggregates, when it has any: then it gives exactly one value.
    pub(crate) aggs: Vec<AggSpec>,
    pub(crate) grouped: bool,
    /// The value: over the table's row, or over the aggregates.
    pub(crate) item: Expr,
    /// `ORDER BY ... LIMIT 1`: the value comes from the first matching
    /// row in this order.
    pub(crate) first_by: Vec<(Expr, bool)>,
    pub(crate) ty: ExprType,
    /// The query block number shown by `EXPLAIN`.
    pub(crate) id: usize,
    /// A subquery planned again for each combination of the outer values
    /// in `keys` (their inner sides unused).
    pub(crate) dep: Option<Rc<crate::dependent::DepSpec>>,
    /// The condition (over the block's row) under which the expression
    /// holding the subquery reads its value: the branch of an `IF`,
    /// `CASE`, `IFNULL`, `COALESCE`, `AND` or `OR` it sits in. Rows where
    /// it isn't true don't run the subquery (SE1761).
    pub(crate) guard: Option<Expr>,
}

/// What a window function computes.
#[derive(Debug, Clone, Copy, PartialEq)]
pub(crate) enum WinFn {
    RowNumber,
    Rank,
    DenseRank,
    PercentRank,
    CumeDist,
    Ntile,
    Lag,
    Lead,
    FirstValue,
    LastValue,
    NthValue,
    Agg(AggKind),
}

/// One window function of a block, over the block's rows (after grouping
/// when the block groups).
#[derive(Debug, Clone)]
pub(crate) struct WinSpec {
    pub(crate) func: WinFn,
    pub(crate) args: Vec<Expr>,
    pub(crate) partition: Vec<Expr>,
    pub(crate) order: Vec<(Expr, bool)>,
    pub(crate) frame: sprig_exec::ops::Frame,
    /// A `RANGE` frame's offset bounds: the value each reaches from the
    /// current row (`key - n`, ...; `FrameBound::Value`).
    pub(crate) range: [Option<Expr>; 2],
    pub(crate) ty: ExprType,
}

impl WinSpec {
    /// Every expression the function reads.
    pub(crate) fn exprs(&self) -> impl Iterator<Item = &Expr> {
        self.args
            .iter()
            .chain(self.partition.iter())
            .chain(self.order.iter().map(|(e, _)| e))
            .chain(self.range.iter().flatten())
    }

    /// The same function with `f` applied to each expression.
    pub(crate) fn map(&self, f: &dyn Fn(&Expr) -> Expr) -> Self {
        Self {
            args: self.args.iter().map(f).collect(),
            partition: self.partition.iter().map(f).collect(),
            order: self.order.iter().map(|(e, d)| (f(e), *d)).collect(),
            range: [self.range[0].as_ref().map(f), self.range[1].as_ref().map(f)],
            ..self.clone()
        }
    }
}

/// A resolved query block.
pub(crate) struct Block {
    pub(crate) rels: Vec<Rel>,
    /// The conjuncts of `WHERE` and of inner joins' `ON`.
    pub(crate) filters: Vec<Expr>,
    pub(crate) semis: Vec<SemiJoin>,
    /// Scalar subqueries tied to this block: each is computed per row
    /// and read through a slot numbered from [`SUBQ_BASE`].
    pub(crate) applies: Vec<Apply>,
    /// Window functions, read through slots numbered from [`WIN_BASE`].
    pub(crate) windows: Vec<WinSpec>,
    pub(crate) items: Vec<Item>,
    pub(crate) group_by: Vec<Expr>,
    pub(crate) aggs: Vec<AggSpec>,
    pub(crate) having: Option<Expr>,
    pub(crate) order_by: Vec<(Expr, bool)>,
    pub(crate) distinct: bool,
    pub(crate) limit: Option<u64>,
    pub(crate) offset: u64,
    /// Whether the block groups its rows (it has `GROUP BY` or an
    /// aggregate).
    pub(crate) grouped: bool,
    /// `GROUP BY ... WITH ROLLUP`.
    pub(crate) rollup: bool,
    /// The block's number in `EXPLAIN`.
    pub(crate) id: usize,
    /// Pairs (outer expression, inner expression) taken out of the
    /// block's `WHERE` when it is a subquery tied to its outer block by
    /// equalities.
    pub(crate) correlated: Vec<(Expr, Expr)>,
    /// The positions in `filters` of inner joins' `ON` conditions (the
    /// client's own, never row-level security's, SE1762).
    pub(crate) on_conds: Vec<usize>,
}

/// What names can be seen from a place in a block.
pub(crate) struct Scope<'a> {
    pub(crate) rels: &'a [Rel],
    pub(crate) star: &'a [StarCol],
    /// The `FROM` items a qualified name may reach (an `ON` condition
    /// sees only the tables of its own join).
    pub(crate) visible: std::ops::Range<usize>,
    /// The enclosing block's scope, for a subquery.
    pub(crate) outer: Option<&'a Scope<'a>>,
}

impl Scope<'_> {
    fn col_expr(&self, sc: StarCol) -> Expr {
        self.rels[sc.rel].cols[sc.col].expr.clone()
    }

    fn unqualified(&self, name: &str, clause: Clause, maria: bool) -> Result<Option<Expr>> {
        let mut found = None;
        for sc in self.star {
            if self.rels[sc.rel].cols[sc.col]
                .name
                .eq_ignore_ascii_case(name)
            {
                if found.is_some() {
                    return Err(ambiguous(name, clause, maria));
                }
                found = Some(*sc);
            }
        }
        Ok(found.map(|sc| self.col_expr(sc)))
    }

    fn qualified(&self, schema: Option<&str>, table: &str, name: &str) -> Option<Expr> {
        let (rel, range) = self.rels.iter().enumerate().find_map(|(i, r)| {
            if !self.visible.contains(&i) {
                return None;
            }
            r.named(schema, table).map(|range| (r, range))
        })?;
        rel.cols[range]
            .iter()
            .find(|c| c.name.eq_ignore_ascii_case(name))
            .map(|c| c.expr.clone())
    }
}

/// The partition, order and frame of an `OVER` clause, with a named
/// window's parts filled in.
fn window_of(
    over: &ast::WindowType,
    named: &[ast::NamedWindowDefinition],
) -> Result<(
    Vec<ast::Expr>,
    Vec<ast::OrderByExpr>,
    Option<ast::WindowFrame>,
)> {
    fn lookup(
        name: &ast::Ident,
        named: &[ast::NamedWindowDefinition],
        depth: usize,
    ) -> Result<(
        Vec<ast::Expr>,
        Vec<ast::OrderByExpr>,
        Option<ast::WindowFrame>,
    )> {
        let Some(def) = named
            .iter()
            .find(|d| d.0.value.eq_ignore_ascii_case(&name.value))
        else {
            return Err(SqlError::new(
                3579,
                "HY000",
                format!("Window name '{}' is not defined.", name.value),
            ));
        };
        if depth > named.len() {
            return Err(SqlError::new(
                3580,
                "HY000",
                "There is a circularity in the window dependency graph.",
            ));
        }
        match &def.1 {
            ast::NamedWindowExpr::NamedWindow(other) => lookup(other, named, depth + 1),
            ast::NamedWindowExpr::WindowSpec(spec) => spec_of(spec, named, depth + 1),
        }
    }
    fn spec_of(
        spec: &ast::WindowSpec,
        named: &[ast::NamedWindowDefinition],
        depth: usize,
    ) -> Result<(
        Vec<ast::Expr>,
        Vec<ast::OrderByExpr>,
        Option<ast::WindowFrame>,
    )> {
        let (mut p, mut o, mut f) = match &spec.window_name {
            Some(n) => lookup(n, named, depth)?,
            None => (Vec::new(), Vec::new(), None),
        };
        if !spec.partition_by.is_empty() {
            p.clone_from(&spec.partition_by);
        }
        if !spec.order_by.is_empty() {
            o.clone_from(&spec.order_by);
        }
        if spec.window_frame.is_some() {
            f.clone_from(&spec.window_frame);
        }
        Ok((p, o, f))
    }
    match over {
        ast::WindowType::NamedWindow(n) => lookup(n, named, 0),
        ast::WindowType::WindowSpec(spec) => spec_of(spec, named, 0),
    }
}

/// The type of a subquery predicate's value: MariaDB's 32-bit integer,
/// MySQL's 64-bit one, `len` characters wide.
fn truth_type(maria: bool, len: u32, nullable: bool) -> ExprType {
    let t = ExprType {
        prec: 1,
        width: if maria { 4 } else { 0 },
        ..ExprType::int(len, false)
    };
    if nullable { t.nullable() } else { t }
}

/// A scope's identity, for telling the blocks of a statement apart.
pub(crate) fn scope_id(s: &Scope<'_>) -> *const () {
    std::ptr::from_ref(s).cast()
}

/// A name answered by a block two or more levels out, with no dependent
/// path recording it: refused (1235). An outer slot reads the block just
/// around the subquery, so it would read the wrong row (the middle
/// block's); the subquery around it then takes the dependent path, which
/// binds the name to its value (SE1389).
fn two_levels_out(seen: &[*const ()]) -> Result<()> {
    if seen.len() > 1 {
        return Err(unsupported("a subquery that reads a query two levels out"));
    }
    Ok(())
}

/// Shifts an expression of an enclosing block into a subquery's slots.
fn to_outer(e: &Expr) -> Expr {
    exprs::remap(e, &|s| s + OUTER_BASE)
}

/// What an expression is being resolved for.
pub(crate) struct ExprCx<'a, 'b> {
    pub(crate) scope: &'a Scope<'a>,
    pub(crate) clause: Clause,
    /// Where aggregates are collected; `None` where they aren't allowed.
    pub(crate) aggs: Option<&'b mut Vec<AggSpec>>,
    /// The select list, where its aliases can be named.
    pub(crate) items: Option<&'a [Item]>,
    /// Whether aliases win over columns for a bare name at the top.
    pub(crate) alias_first: bool,
    /// `HAVING`: a select-list alias wins over a column of the same name
    /// at any depth outside an aggregate, unless that column is one of
    /// these `GROUP BY` expressions (MySQL's and MariaDB's rule, SE1341).
    pub(crate) having_group: Option<&'a [Expr]>,
    /// Where scalar subqueries tied to the block are collected; `None`
    /// where the clause can't hold one.
    pub(crate) applies: Option<&'b mut Vec<Apply>>,
    /// Where window functions are collected; `None` where they aren't
    /// allowed.
    pub(crate) windows: Option<&'b mut Vec<WinSpec>>,
    /// The block's named windows (`WINDOW w AS (...)`).
    pub(crate) named: &'a [ast::NamedWindowDefinition],
    in_agg: bool,
    /// The conditions of the branches the expression being resolved sits
    /// in (an `IF`'s condition for its second argument, its negation for
    /// the third, ...): a per-row subquery found here runs only where all
    /// hold (`Apply::guard`, SE1761).
    guards: Vec<Expr>,
}

impl<'a, 'b> ExprCx<'a, 'b> {
    pub(crate) fn new(scope: &'a Scope<'a>, clause: Clause) -> Self {
        Self {
            scope,
            clause,
            aggs: None,
            items: None,
            alias_first: false,
            having_group: None,
            applies: None,
            windows: None,
            named: &[],
            in_agg: false,
            guards: Vec::new(),
        }
    }

    /// The branch conditions in force, as one condition.
    fn guard(&self) -> Option<Expr> {
        crate::exprs::and_all(self.guards.iter().cloned())
    }
}

/// The fractional-second digits a temporal literal's text gives (at most
/// 6): those after a `.` that follows the last `:`.
fn literal_fsp(s: &str) -> u8 {
    let tail = s.trim();
    let tail = tail.rfind(':').map_or(tail, |i| &tail[i..]);
    tail.find('.').map_or(0, |i| {
        let n = tail[i + 1..]
            .chars()
            .take_while(char::is_ascii_digit)
            .count();
        u8::try_from(n.min(6)).unwrap_or(6)
    })
}

/// Reserved words that call a function without parentheses and that the
/// parser reads as names (it reads `CURRENT_DATE`, `CURRENT_TIME`,
/// `CURRENT_TIMESTAMP`, `LOCALTIME` and `LOCALTIMESTAMP` as calls itself).
/// Unquoted, they are never a column.
fn niladic(word: &str) -> bool {
    ["CURRENT_USER", "UTC_DATE", "UTC_TIME", "UTC_TIMESTAMP"]
        .iter()
        .any(|w| w.eq_ignore_ascii_case(word))
}

fn ident_text(parts: &[ast::Ident]) -> String {
    parts
        .iter()
        .map(|i| i.value.as_str())
        .collect::<Vec<_>>()
        .join(".")
}

pub(crate) fn object_name(name: &ast::ObjectName) -> Result<Vec<String>> {
    name.0
        .iter()
        .map(|p| match p {
            ast::ObjectNamePart::Identifier(i) => Ok(i.value.clone()),
            ast::ObjectNamePart::Function(_) => Err(unsupported("a computed name")),
        })
        .collect()
}

fn number(text: &str) -> Expr {
    if text.contains(['e', 'E']) {
        Expr::Double(text.to_owned())
    } else if text.contains('.') {
        let t = if text.starts_with('.') {
            format!("0{text}")
        } else {
            text.to_owned()
        };
        Expr::Decimal(t.trim_end_matches('.').to_owned())
    } else {
        Expr::Int(text.to_owned())
    }
}

/// A bit literal's (`b'101'`) bytes: its bits, big-endian, in as many
/// bytes as they need; `b''` is the empty string on both servers (a `SET`
/// stores it as the empty set, SE1470).
fn bit_bytes(s: &str) -> Option<Vec<u8>> {
    if !s.bytes().all(|b| b == b'0' || b == b'1') {
        return None;
    }
    if s.is_empty() {
        return Some(Vec::new());
    }
    let mut out = vec![0u8; s.len().div_ceil(8).max(1)];
    let n = out.len() * 8;
    for (i, b) in s.bytes().rev().enumerate() {
        if b == b'1' {
            let bit = n - 1 - i;
            out[bit / 8] |= 1 << (7 - bit % 8);
        }
    }
    Some(out)
}

fn hex_bytes(s: &str) -> Option<Vec<u8>> {
    let s = if s.len() % 2 == 1 {
        format!("0{s}")
    } else {
        s.to_owned()
    };
    (0..s.len() / 2)
        .map(|i| u8::from_str_radix(&s[2 * i..2 * i + 2], 16).ok())
        .collect()
}

/// Whether `q` selects one literal (or a scalar subquery of one), not a
/// function's result.
fn hex_item(q: &ast::Query) -> bool {
    let select = match &*q.body {
        ast::SetExpr::Select(s) => s,
        ast::SetExpr::Query(q) => return hex_item(q),
        _ => return false,
    };
    let [item] = select.projection.as_slice() else {
        return false;
    };
    let (ast::SelectItem::UnnamedExpr(e) | ast::SelectItem::ExprWithAlias { expr: e, .. }) = item
    else {
        return false;
    };
    let mut e = e;
    while let ast::Expr::Nested(x) = e {
        e = x;
    }
    match e {
        ast::Expr::Value(_) => true,
        ast::Expr::Subquery(q) => hex_item(q),
        _ => false,
    }
}

/// A value as a literal expression of the same family.
pub(crate) fn literal(v: &Value, ty: &ExprType) -> Expr {
    let cast_str = |text: String, target: CastTarget| Expr::Cast(Box::new(Expr::Str(text)), target);
    let signed = |text: String| match text.strip_prefix('-') {
        Some(rest) => (true, rest.to_owned()),
        None => (false, text),
    };
    let fsp = if ty.kind.is_temporal() {
        ty.dec.min(6)
    } else {
        6
    };
    match v {
        Value::Null => Expr::Null,
        Value::Int(i) => Expr::int(*i),
        Value::UInt(u) | Value::Bit(u) | Value::Set(u) => Expr::Int(u.to_string()),
        Value::Year(y) => Expr::Int(y.to_string()),
        Value::Enum(e) => Expr::Int(e.to_string()),
        Value::Decimal(d) => {
            let (neg, text) = signed(d.to_string());
            let e = if text.contains('.') {
                Expr::Decimal(text)
            } else {
                // A whole number that is a decimal keeps its type.
                Expr::Cast(
                    Box::new(Expr::Int(text)),
                    CastTarget::Decimal(ty.prec.clamp(1, 65), 0),
                )
            };
            if neg { Expr::Neg(Box::new(e)) } else { e }
        }
        Value::Double(_) | Value::Float(_) => {
            let x = match v {
                Value::Double(x) => *x,
                Value::Float(f) => f64::from(*f),
                _ => 0.0,
            };
            let (neg, text) = signed(format!("{x:e}"));
            let e = Expr::Double(text);
            if neg { Expr::Neg(Box::new(e)) } else { e }
        }
        // A JSON value (a subquery's, computed once) stays a JSON value.
        Value::Str(_) | Value::Json(_) if ty.json => Expr::Typed(Box::new((v.clone(), *ty))),
        Value::Str(s) | Value::Json(s) => Expr::Str(String::from_utf8_lossy(s).into_owned()),
        Value::Bytes(b) => Expr::Cast(Box::new(Expr::Hex(b.to_vec())), CastTarget::Binary(None)),
        Value::Date(d) => cast_str(d.to_string(), CastTarget::Date),
        Value::Time(t) => cast_str(t.to_string(), CastTarget::Time(fsp)),
        Value::DateTime(d) => cast_str(d.to_string(), CastTarget::DateTime(fsp)),
        Value::Timestamp(t) => Expr::Int(t.seconds.to_string()),
    }
}

/// The servers' refusal of a cast type's precision or scale (black-box,
/// 18 Dec 2026; SE2527, SE2627): a `TIME` or `DATETIME` precision over 6
/// and a `DECIMAL` precision over 65 are 1426; then MariaDB refuses a
/// scale over 38 (1425), before a scale over the precision (1427); MySQL
/// refuses a scale over the precision (1427), then a scale over 30
/// (1425). MySQL names the cast (`'CAST'`) for a temporal type and the
/// operand for `DECIMAL`; MariaDB names the operand, as it prints it (a
/// string without its quotes). `None`: the type is in bounds.
fn cast_bounds(dt: &ast::DataType, operand: &ast::Expr, maria: bool) -> Option<SqlError> {
    use ast::DataType as D;
    // MySQL prints a string operand with its quotes (`''2.5''`), MariaDB
    // without (black-box, SE2627).
    let shown = || match operand {
        ast::Expr::Value(v) => match &v.value {
            ast::Value::SingleQuotedString(s) | ast::Value::DoubleQuotedString(s) if maria => {
                s.clone()
            }
            ast::Value::SingleQuotedString(s) | ast::Value::DoubleQuotedString(s) => {
                format!("'{s}'")
            }
            other => other.to_string(),
        },
        other => other.to_string(),
    };
    let precision = |p: u64, max: u64, name: String| {
        SqlError::new(
            1426,
            "42000",
            if maria {
                format!(
                    "Too big precision specified for '{}'. Maximum is {max}",
                    shown()
                )
            } else {
                format!("Too-big precision {p} specified for '{name}'. Maximum is {max}.")
            },
        )
    };
    match dt {
        D::Time(Some(f), _) | D::Datetime(Some(f)) if *f > 6 => {
            Some(precision(*f, 6, "CAST".to_owned()))
        }
        D::Decimal(info) | D::Dec(info) | D::Numeric(info) => {
            let (p, s) = match info {
                ast::ExactNumberInfo::None => return None,
                ast::ExactNumberInfo::Precision(p) => (*p, 0),
                ast::ExactNumberInfo::PrecisionAndScale(p, s) => (*p, u64::try_from(*s).ok()?),
            };
            if p > 65 {
                return Some(precision(p, 65, shown()));
            }
            if maria && s > 38 {
                return Some(SqlError::new(
                    1425,
                    "42000",
                    format!("Too big scale specified for '{}'. Maximum is 38", shown()),
                ));
            }
            if s > p {
                return Some(SqlError::new(
                    1427,
                    "42000",
                    format!(
                        "For float(M,D), double(M,D) or decimal(M,D), M must be >= D (column ''){}",
                        if maria { "" } else { "." }
                    ),
                ));
            }
            (!maria && s > 30).then(|| {
                SqlError::new(
                    1425,
                    "42000",
                    format!(
                        "Too big scale {s} specified for column '{}'. Maximum is 30.",
                        shown()
                    ),
                )
            })
        }
        _ => None,
    }
}

fn cast_target(dt: &ast::DataType, operand: &ast::Expr, maria: bool) -> Result<CastTarget> {
    use ast::DataType as D;
    if let Some(e) = cast_bounds(dt, operand, maria) {
        return Err(e);
    }
    // MariaDB's `UUID`, `INET4` and `INET6`; MySQL's grammar has none.
    let fbt = match dt {
        D::Uuid => Some(sprig_engine::row::Fbt::Uuid),
        D::Custom(name, args) if args.is_empty() => {
            match name.to_string().to_ascii_uppercase().as_str() {
                "INET4" => Some(sprig_engine::row::Fbt::Inet4),
                "INET6" => Some(sprig_engine::row::Fbt::Inet6),
                _ => None,
            }
        }
        _ => None,
    };
    if let Some(f) = fbt {
        if maria {
            return Ok(CastTarget::Fbt(f));
        }
        return Err(SqlError::new(
            1064,
            "42000",
            format!(
                "You have an error in your SQL syntax; check the manual that corresponds to your \
                 MySQL server version for the right syntax to use near '{})' at line 1",
                f.name().to_ascii_uppercase()
            ),
        ));
    }
    let len = |l: &Option<ast::CharacterLength>| match l {
        Some(ast::CharacterLength::IntegerLength { length, .. }) => {
            Some(u32::try_from(*length).unwrap_or(u32::MAX))
        }
        _ => None,
    };
    Ok(match dt {
        D::Signed | D::SignedInteger | D::Int(_) | D::Integer(_) | D::BigInt(_) => {
            CastTarget::Signed
        }
        D::Unsigned | D::UnsignedInteger => CastTarget::Unsigned,
        D::Decimal(info) | D::Dec(info) | D::Numeric(info) => match info {
            ast::ExactNumberInfo::None => CastTarget::Decimal(10, 0),
            ast::ExactNumberInfo::Precision(p) => CastTarget::Decimal((*p).min(65) as u8, 0),
            ast::ExactNumberInfo::PrecisionAndScale(p, s) => {
                CastTarget::Decimal((*p).min(65) as u8, (*s).clamp(0, 38) as u8)
            }
        },
        D::Double(_) | D::DoublePrecision | D::Real | D::Float(_) => CastTarget::Double,
        D::Char(l) | D::Character(l) | D::Varchar(l) => CastTarget::Char(len(l)),
        D::Binary(l) => CastTarget::Binary(l.map(|n| u32::try_from(n).unwrap_or(u32::MAX))),
        D::Date => CastTarget::Date,
        D::Time(f, _) => CastTarget::Time(f.unwrap_or(0).min(6) as u8),
        D::Datetime(f) => CastTarget::DateTime(f.unwrap_or(0).min(6) as u8),
        D::JSON => CastTarget::Json,
        other => return Err(unsupported(&format!("CAST AS {other}"))),
    })
}

fn agg_kind(name: &str) -> Option<AggKind> {
    Some(match name {
        "COUNT" => AggKind::Count,
        "SUM" => AggKind::Sum,
        "AVG" => AggKind::Avg,
        "MIN" => AggKind::Min,
        "MAX" => AggKind::Max,
        "GROUP_CONCAT" => AggKind::GroupConcat,
        "STD" | "STDDEV" | "STDDEV_POP" => AggKind::StdPop,
        "STDDEV_SAMP" => AggKind::StdSamp,
        "VARIANCE" | "VAR_POP" => AggKind::VarPop,
        "VAR_SAMP" => AggKind::VarSamp,
        "BIT_AND" => AggKind::BitAnd,
        "BIT_OR" => AggKind::BitOr,
        "BIT_XOR" => AggKind::BitXor,
        _ => return None,
    })
}

impl Cx<'_> {
    fn maria(&self) -> bool {
        self.session.persona.is_maria()
    }

    /// The literal a `?` stands for in this execution.
    fn param(&self, text: &str) -> Result<Expr> {
        let index: usize = text
            .trim_start_matches('?')
            .parse()
            .map_err(|_| unsupported("a named parameter"))?;
        let v = self
            .params
            .get(index)
            .ok_or_else(|| SqlError::new(1210, "HY000", "Incorrect arguments to EXECUTE"))?;
        let ty = match v {
            Value::Str(_) => ExprType {
                mb3: self.session.connection_mb3,
                ..ExprType::string(
                    0,
                    self.session.collation_connection,
                    sprig_exec::types::Derivation::Coercible,
                )
            },
            Value::Decimal(d) => ExprType::decimal(65, u32::from(d.scale()), false),
            _ => ExprType::datetime(6),
        };
        // Bytes that aren't UTF-8 (a UTF-8 client's raw bytes): kept as
        // they are, as MariaDB keeps them, not replaced (SE1022).
        if let Value::Str(b) = v
            && std::str::from_utf8(b).is_err()
        {
            return Ok(Expr::Typed(Box::new((v.clone(), ty))));
        }
        Ok(literal(v, &ty))
    }

    /// A string constant with a character set introducer: `_utf8mb4`,
    /// `_utf8mb3`, `_utf8`, `_latin1`, `_ascii`, `_binary` (the character
    /// sets the engine stores). Its bytes are the introducer's character
    /// set's, as the servers take them: the statement's bytes for a
    /// string (a `latin1` client's arrive as `_latin1 X'..'`, SE1012), the
    /// digits' for `X'..'`. Other character sets are refused (1235).
    fn introduced(&self, cs: &str, value: &ast::Expr) -> Result<Expr> {
        let refused = || unsupported(&format!("the introducer _{cs}"));
        let ast::Expr::Value(v) = value else {
            return Err(refused());
        };
        let bytes: Vec<u8> = match &v.value {
            SqlValue::SingleQuotedString(s) | SqlValue::DoubleQuotedString(s) => {
                s.clone().into_bytes()
            }
            SqlValue::HexStringLiteral(h) => {
                hex_bytes(h).ok_or_else(|| unsupported("a malformed hex literal"))?
            }
            _ => return Err(refused()),
        };
        self.introduced_bytes(cs, bytes, false)
    }

    /// [`Self::introduced`] of the string's bytes. `national`: `N'..'`,
    /// `utf8mb3` with `utf8mb3_general_ci` on both servers (the national
    /// character set's own default).
    fn introduced_bytes(&self, cs: &str, bytes: Vec<u8>, national: bool) -> Result<Expr> {
        use sprig_engine::keys::collation::{Charset, Collation as C};
        let l = cs.to_ascii_lowercase();
        let coll = match (l.as_str(), self.maria()) {
            _ if national => C::Utf8mb4GeneralCi,
            ("binary", _) => C::Binary,
            ("utf8mb4" | "utf8mb3" | "utf8", true) => C::Utf8mb4Uca1400AiCi,
            ("utf8mb4", false) => C::Utf8mb4Mysql0900AiCi,
            ("utf8mb3" | "utf8", false) => C::Utf8mb4GeneralCi,
            ("latin1", _) => C::Latin1SwedishCi,
            ("ascii", _) => C::AsciiGeneralCi,
            // (SE1859) MariaDB maps utf16 through `character_set_collations`.
            ("utf16" | "utf16le" | "sjis" | "cp932" | "eucjpms" | "koi8r" | "latin7", maria) => {
                let name = match l.as_str() {
                    "utf16" if maria => "utf16_uca1400_ai_ci",
                    "utf16" => "utf16_general_ci",
                    "utf16le" => "utf16le_general_ci",
                    "sjis" => "sjis_japanese_ci",
                    "cp932" => "cp932_japanese_ci",
                    "eucjpms" => "eucjpms_japanese_ci",
                    "koi8r" => "koi8r_general_ci",
                    _ => "latin7_general_ci",
                };
                let flavor = if maria {
                    sprig_engine::keys::collation::Flavor::MariaDb
                } else {
                    sprig_engine::keys::collation::Flavor::MySql
                };
                C::resolve(name, flavor).unwrap_or(C::Binary)
            }
            _ => {
                return Err(SqlError::new(
                    1235,
                    "42000",
                    format!(
                        "The character set introducer '_{cs}' isn't supported on the SprigDB engine, \
                         which stores utf8mb4, utf8mb3, utf16, utf16le, latin1, latin7, koi8r, ascii, \
                         sjis, cp932, eucjpms and binary strings"
                    ),
                ));
            }
        };
        let mb3 = matches!(l.as_str(), "utf8mb3" | "utf8");
        let coercible = sprig_exec::types::Derivation::Coercible;
        if coll == C::Binary {
            let n = u32::try_from(bytes.len()).unwrap_or(u32::MAX);
            return Ok(literal(
                &Value::Bytes(bytes::Bytes::from(bytes)),
                &ExprType::string(n, C::Binary, coercible),
            ));
        }
        // A single-byte set: the bytes are its characters, kept as they
        // are (a value's bytes are its collation's character set's).
        if !coll.charset().holds_utf8() {
            let n = u32::try_from(bytes.len()).unwrap_or(u32::MAX);
            let ascii = bytes.is_ascii();
            let ty = ExprType {
                ascii,
                ..ExprType::string(n, coll, coercible)
            };
            return Ok(Expr::Typed(Box::new((
                Value::Str(bytes::Bytes::from(bytes)),
                ty,
            ))));
        }
        // (SE1858) A multi-byte set other than utf8mb4 is held as UTF-8:
        // its own bytes read into it (an odd count of utf16 bytes has a
        // zero byte in front, as both servers read it).
        let cs = coll.charset();
        let bytes = if cs == Charset::Utf8mb4 {
            bytes
        } else {
            let mut own = bytes;
            if matches!(cs, Charset::Utf16 | Charset::Utf16le) && own.len() % 2 == 1 {
                own.insert(0, 0);
            }
            match cs.from_octets(&own) {
                (held, None) => held,
                (_, Some(at)) => {
                    let hex =
                        own[at..own.len().min(at + 3)]
                            .iter()
                            .fold(String::new(), |mut h, b| {
                                use std::fmt::Write as _;
                                let _ = write!(h, "{b:02X}");
                                h
                            });
                    return Err(SqlError::new(
                        1300,
                        "HY000",
                        format!("Invalid {} character string: '{hex}'", cs.name()),
                    ));
                }
            }
        };
        // Bytes that aren't text of the set: refused (both servers warn
        // 1300 and keep the bytes in a query, and refuse them in a write).
        let text = String::from_utf8(bytes).map_err(|e| {
            let at = e.utf8_error().valid_up_to();
            let bad = e.as_bytes();
            let hex = bad[at..bad.len().min(at + 3)]
                .iter()
                .fold(String::new(), |mut h, b| {
                    use std::fmt::Write as _;
                    let _ = write!(h, "{b:02X}");
                    h
                });
            let name = if mb3 { "utf8mb3" } else { "utf8mb4" };
            SqlError::new(
                1300,
                "HY000",
                format!("Invalid {name} character string: '{hex}'"),
            )
        })?;
        let n = u32::try_from(text.chars().count()).unwrap_or(u32::MAX);
        let ascii = text.is_ascii();
        let v = Value::Str(bytes::Bytes::from(text.into_bytes()));
        let ty = ExprType::string(n, coll, coercible);
        if mb3 || coll != self.session.collation_connection {
            // Typed, so the value keeps its own collation (not the
            // connection's) and its character set's name.
            return Ok(Expr::Typed(Box::new((v, ExprType { mb3, ascii, ..ty }))));
        }
        Ok(literal(&v, &ty))
    }

    fn name_expr(&mut self, parts: &[ast::Ident], x: &ExprCx<'_, '_>, top: bool) -> Result<Expr> {
        let maria = self.maria();
        let text = ident_text(parts);
        let not_found = || unknown_column(&text, x.clause, maria);
        // A select-list name that stands for two different expressions
        // can't be referred to.
        let alias_of = |name: &str| -> Result<Option<Expr>> {
            let mut found: Option<&Expr> = None;
            for i in x.items.unwrap_or(&[]) {
                if i.alias
                    .as_deref()
                    .is_some_and(|a| a.eq_ignore_ascii_case(name))
                {
                    if found.is_some_and(|f| *f != i.expr) {
                        return Err(ambiguous(name, x.clause, maria));
                    }
                    found = Some(&i.expr);
                }
            }
            Ok(found.cloned())
        };
        match parts {
            [name] => {
                let name = name.value.as_str();
                if x.alias_first && top && !x.in_agg {
                    if let Some(e) = alias_of(name)? {
                        return Ok(e);
                    }
                }
                if let Some(group) = x.having_group
                    && !x.in_agg
                    && let Some(a) = alias_of(name)?
                {
                    let grouped = x
                        .scope
                        .unqualified(name, x.clause, maria)
                        .ok()
                        .flatten()
                        .is_some_and(|c| group.contains(&c));
                    if !grouped {
                        return Ok(a);
                    }
                }
                if let Some(e) = x.scope.unqualified(name, x.clause, maria)? {
                    return Ok(e);
                }
                if !x.in_agg {
                    if let Some(e) = alias_of(name)? {
                        return Ok(e);
                    }
                }
                let mut outer = x.scope.outer;
                let mut seen: Vec<*const ()> = Vec::new();
                while let Some(o) = outer {
                    seen.push(scope_id(o));
                    if let Some(e) = o.unqualified(name, x.clause, maria)? {
                        if let Some(r) = self.recorded(&[name], &e, &seen)? {
                            return Ok(r);
                        }
                        two_levels_out(&seen)?;
                        self.outer_refs += 1;
                        return Ok(to_outer(&e));
                    }
                    outer = o.outer;
                }
                if let Some(e) = self.bound_outer.as_ref().and_then(|b| b.find(&[name])) {
                    return Ok(e);
                }
                Err(not_found())
            }
            [table, name] => self.qualified_name(None, &table.value, &name.value, x, &text),
            [schema, table, name] => {
                self.qualified_name(Some(&schema.value), &table.value, &name.value, x, &text)
            }
            _ => Err(not_found()),
        }
    }

    fn qualified_name(
        &mut self,
        schema: Option<&str>,
        table: &str,
        name: &str,
        x: &ExprCx<'_, '_>,
        text: &str,
    ) -> Result<Expr> {
        if let Some(e) = x.scope.qualified(schema, table, name) {
            return Ok(e);
        }
        let mut parts: Vec<&str> = schema.into_iter().collect();
        parts.push(table);
        parts.push(name);
        let mut outer = x.scope.outer;
        let mut seen: Vec<*const ()> = Vec::new();
        while let Some(o) = outer {
            seen.push(scope_id(o));
            if let Some(e) = o.qualified(schema, table, name) {
                if let Some(r) = self.recorded(&parts, &e, &seen)? {
                    return Ok(r);
                }
                two_levels_out(&seen)?;
                self.outer_refs += 1;
                return Ok(to_outer(&e));
            }
            outer = o.outer;
        }
        if let Some(e) = self.bound_outer.as_ref().and_then(|b| b.find(&parts)) {
            return Ok(e);
        }
        Err(unknown_column(text, x.clause, self.maria()))
    }

    /// `MATCH (columns) AGAINST (text [modifier])`: the host's full-text
    /// search, as `SPRIG_FT_MATCH(spec, text, primary key columns...)`
    /// (`sprig_exec::FullText`). The columns must be one stored table's,
    /// and the table must have a primary key: the host answers each row's
    /// score by it.
    fn match_against(
        &mut self,
        columns: &[ast::ObjectName],
        value: &ast::ValueWithSpan,
        modifier: Option<&ast::SearchModifier>,
        x: &mut ExprCx<'_, '_>,
    ) -> Result<Expr> {
        let bad = || SqlError::new(1210, "HY000", "Incorrect arguments to MATCH");
        let mut at: Option<usize> = None;
        let mut names = Vec::with_capacity(columns.len());
        for c in columns {
            let parts: Vec<ast::Ident> =
                c.0.iter()
                    .filter_map(|p| match p {
                        ast::ObjectNamePart::Identifier(i) => Some(i.clone()),
                        ast::ObjectNamePart::Function(_) => None,
                    })
                    .collect();
            let Expr::Column(cr) = self.name_expr(&parts, x, false)? else {
                return Err(bad());
            };
            let r = x
                .scope
                .rels
                .iter()
                .position(|r| cr.slot >= r.base && cr.slot < r.base + r.width)
                .ok_or_else(bad)?;
            if at.is_some_and(|a| a != r) {
                return Err(bad());
            }
            at = Some(r);
            names.push(cr);
        }
        let rel = &x.scope.rels[at.ok_or_else(bad)?];
        let RelKind::Table(t) = &rel.kind else {
            return Err(unsupported("MATCH over a derived table"));
        };
        // The row's key: the primary key, or the hidden row number a table
        // without one is keyed by (its last, invisible column).
        let key_cols: Vec<usize> = match &t.primary {
            Some(pk) => pk.parts.iter().map(|p| p.column).collect(),
            None => match t.columns.last() {
                Some(c) if c.invisible && c.name == "_sprig_hidden_row" => {
                    vec![t.columns.len() - 1]
                }
                _ => return Err(unsupported("MATCH on a table without a primary key")),
            },
        };
        let columns = names
            .iter()
            .map(|c| {
                t.columns
                    .get(c.slot - rel.base)
                    .map_or_else(|| c.name.clone(), |d| d.name.clone())
            })
            .collect();
        let mode = match modifier {
            None | Some(ast::SearchModifier::InNaturalLanguageMode) => sprig_exec::FtMode::Natural,
            Some(ast::SearchModifier::InBooleanMode) => sprig_exec::FtMode::Boolean,
            Some(
                ast::SearchModifier::InNaturalLanguageModeWithQueryExpansion
                | ast::SearchModifier::WithQueryExpansion,
            ) => sprig_exec::FtMode::Expansion,
        };
        let spec = sprig_exec::FtSpec {
            schema: t.schema.clone(),
            table: t.name.clone(),
            columns,
            mode,
        };
        let text = match &value.value {
            SqlValue::SingleQuotedString(s) | SqlValue::DoubleQuotedString(s) => {
                Expr::Str(s.clone())
            }
            SqlValue::Null => Expr::Null,
            SqlValue::Number(n, _) => number(n),
            SqlValue::Placeholder(p) => self.param(p)?,
            // `X'..'`: the text's bytes (how bound values come written in
            // on the gateway's text paths).
            SqlValue::HexStringLiteral(h) => Expr::Str(
                hex_bytes(h)
                    .and_then(|b| String::from_utf8(b).ok())
                    .ok_or_else(bad)?,
            ),
            _ => return Err(bad()),
        };
        let mut args = vec![Expr::Keyword(spec.encode()), text];
        for col in key_cols {
            let c = t.columns.get(col).ok_or_else(bad)?;
            args.push(Expr::Column(ColumnRef {
                slot: rel.base + col,
                ty: c.ty,
                nullable: c.nullable,
                name: c.name.clone(),
                mb3: c.mb3,
                zerofill: c.zerofill,
            }));
        }
        Ok(Expr::Func(sprig_exec::FtSpec::FUNCTION.into(), args))
    }

    fn boxed(&mut self, e: &ast::Expr, x: &mut ExprCx<'_, '_>) -> Result<Box<Expr>> {
        Ok(Box::new(self.expr_in(e, x, false)?))
    }

    /// `f` with branch condition `pushed` in force (`ExprCx::guards`,
    /// SE1761). A condition that reads an aggregate or a window function
    /// can't be checked per row before them: then none is pushed, and a
    /// subquery inside runs on every row, as before.
    fn guarded<T>(
        &mut self,
        pushed: Option<Expr>,
        x: &mut ExprCx<'_, '_>,
        f: impl FnOnce(&mut Self, &mut ExprCx<'_, '_>) -> Result<T>,
    ) -> Result<T> {
        let pushed = pushed.filter(|g| {
            exprs::slots(g)
                .iter()
                .all(|s| *s < WIN_BASE || (SUBQ_BASE..AGG_BASE).contains(s))
        });
        let Some(g) = pushed else {
            return f(self, x);
        };
        x.guards.push(g);
        let r = f(self, x);
        x.guards.pop();
        r
    }

    /// Resolves an expression.
    pub(crate) fn expr(&mut self, e: &ast::Expr, x: &mut ExprCx<'_, '_>) -> Result<Expr> {
        self.expr_in(e, x, true)
    }

    fn expr_in(&mut self, e: &ast::Expr, x: &mut ExprCx<'_, '_>, top: bool) -> Result<Expr> {
        use ast::Expr as A;
        Ok(match e {
            // `@v`: a user variable, read through the session.
            A::Identifier(_) if user_var(e).is_some() => Expr::Func(
                "SPRIG_USER_VAR".into(),
                vec![Expr::Keyword(user_var(e).unwrap_or_default())],
            ),
            // A reserved word that is a function without its parentheses
            // (`CURRENT_USER`, `UTC_DATE`, ...): the parser leaves it a name.
            A::Identifier(i) if i.quote_style.is_none() && niladic(&i.value) => self.function(
                &ast::Function {
                    name: ast::ObjectName::from(i.clone()),
                    uses_odbc_syntax: false,
                    parameters: ast::FunctionArguments::None,
                    args: ast::FunctionArguments::None,
                    within_group: Vec::new(),
                    filter: None,
                    null_treatment: None,
                    over: None,
                },
                x,
            )?,
            A::Identifier(i) => self.name_expr(std::slice::from_ref(i), x, top)?,
            A::CompoundIdentifier(parts) => self.name_expr(parts, x, top)?,
            A::Nested(inner) => self.expr_in(inner, x, top)?,
            A::Value(v) => match &v.value {
                SqlValue::Number(n, _) => number(n),
                SqlValue::SingleQuotedString(s) | SqlValue::DoubleQuotedString(s) => {
                    Expr::Str(s.clone())
                }
                SqlValue::HexStringLiteral(h) => {
                    let b = hex_bytes(h).ok_or_else(|| unsupported("a malformed hex literal"))?;
                    // MariaDB reads `X'..'` as a binary string, as
                    // `_binary X'..'`: beside a number it is its text's
                    // number (`X'31' + 0` is 1). `0x..` and MySQL's
                    // `X'..'` are the bytes' number there (SE1208).
                    if self.maria() && crate::dialect::hex_quoted(v) {
                        self.introduced_bytes("binary", b, false)?
                    } else {
                        Expr::Hex(b)
                    }
                }
                // `b'101'`: on both servers a number beside numbers and a
                // binary string beside strings, as `0x..` is.
                SqlValue::SingleQuotedByteStringLiteral(bits)
                | SqlValue::DoubleQuotedByteStringLiteral(bits) => Expr::Hex(
                    bit_bytes(bits).ok_or_else(|| unsupported("a malformed bit literal"))?,
                ),
                SqlValue::Boolean(b) => Expr::Bool(*b),
                SqlValue::Null => Expr::Null,
                SqlValue::Placeholder(p) => self.param(p)?,
                // `N'..'`: the national character set, utf8mb3 on both.
                SqlValue::NationalStringLiteral(s) => {
                    self.introduced_bytes("utf8mb3", s.clone().into_bytes(), true)?
                }
                other => return Err(unsupported(&format!("the literal {other}"))),
            },
            // `_cs 'text'`, `_cs X'..'`: a constant in that character set
            // with its default collation, as coercible as a plain string.
            A::Prefixed { prefix, value } if prefix.value.starts_with('_') => {
                self.introduced(&prefix.value[1..], value)?
            }
            A::TypedString(t) => {
                let s = match &t.value.value {
                    SqlValue::SingleQuotedString(s) | SqlValue::DoubleQuotedString(s) => s.clone(),
                    other => return Err(unsupported(&format!("the literal {other}"))),
                };
                // The literal's own fractional digits are its precision, as
                // both servers type `TIME '12:13:14'` (0) and `TIME
                // '12:13:14.5'` (1) (SE1359).
                let fsp = literal_fsp(&s);
                let target = match t.data_type {
                    ast::DataType::Date => CastTarget::Date,
                    ast::DataType::Time(..) => CastTarget::Time(fsp),
                    ast::DataType::Timestamp(..) | ast::DataType::Datetime(_) => {
                        CastTarget::DateTime(fsp)
                    }
                    _ => return Err(unsupported("a typed literal")),
                };
                Expr::Cast(Box::new(Expr::Str(s)), target)
            }
            A::UnaryOp { op, expr } => {
                let inner = self.boxed(expr, x)?;
                match op {
                    UnaryOperator::Plus => *inner,
                    UnaryOperator::Minus => Expr::Neg(inner),
                    UnaryOperator::Not | UnaryOperator::BangNot => Expr::Not(inner),
                    UnaryOperator::BitwiseNot => Expr::BitNot(inner),
                    other => return Err(unsupported(&format!("the operator {other}"))),
                }
            }
            A::BinaryOp {
                left,
                op: op @ (BinaryOperator::Eq | BinaryOperator::NotEq),
                right,
            } if matches!((&**left, &**right), (A::Tuple(l), A::Tuple(r))
                if l.len() != r.len()
                    || !l.iter().chain(r.iter()).any(|e| matches!(e, A::Tuple(_)))) =>
            {
                // A row equality of single values, column by column (so the
                // key lookups see each column); nested rows go to the
                // expression engine's row comparison below.
                let (A::Tuple(l), A::Tuple(r)) = (&**left, &**right) else {
                    return Err(unsupported("this row comparison"));
                };
                if l.len() != r.len() || l.is_empty() {
                    return Err(SqlError::new(
                        1241,
                        "21000",
                        format!("Operand should contain {} column(s)", l.len()),
                    ));
                }
                let mut parts = Vec::with_capacity(l.len());
                for (a, b) in l.iter().zip(r) {
                    let a = self.boxed(a, x)?;
                    parts.push(Expr::Binary(BinOp::Eq, a, self.boxed(b, x)?));
                }
                let all = exprs::and_all(parts).unwrap_or(Expr::Bool(true));
                if *op == BinaryOperator::Eq {
                    all
                } else {
                    Expr::Not(Box::new(all))
                }
            }
            // Any other comparison with a row operand, such as keyset
            // pagination's `(created, id) < (?, ?)`: the expression engine's
            // row comparison (`ROW`), with each server's shape errors. In a
            // filter, `(a, ...) < (x, ...)` also gets the implied `a <= x`
            // (true, false or unknown exactly when needed, so the answer is
            // unchanged) for the range analysis of the first column.
            A::BinaryOp {
                left,
                op:
                    op @ (BinaryOperator::Eq
                    | BinaryOperator::NotEq
                    | BinaryOperator::Lt
                    | BinaryOperator::LtEq
                    | BinaryOperator::Gt
                    | BinaryOperator::GtEq
                    | BinaryOperator::Spaceship),
                right,
            } if matches!(&**left, A::Tuple(_)) || matches!(&**right, A::Tuple(_)) => {
                let bop = match op {
                    BinaryOperator::Eq => BinOp::Eq,
                    BinaryOperator::NotEq => BinOp::Ne,
                    BinaryOperator::Lt => BinOp::Lt,
                    BinaryOperator::LtEq => BinOp::Le,
                    BinaryOperator::Gt => BinOp::Gt,
                    BinaryOperator::GtEq => BinOp::Ge,
                    _ => BinOp::NullSafeEq,
                };
                let implied = match (&**left, &**right, bop) {
                    (A::Tuple(l), A::Tuple(r), BinOp::Lt | BinOp::Le | BinOp::Gt | BinOp::Ge)
                        if matches!(x.clause, Clause::Where | Clause::On)
                            && l.len() == r.len()
                            && l.len() > 1
                            && matches!(l[0], A::Identifier(_) | A::CompoundIdentifier(_))
                            && matches!(
                                r[0],
                                A::Value(_) | A::Identifier(_) | A::CompoundIdentifier(_)
                            ) =>
                    {
                        let first = match bop {
                            BinOp::Lt | BinOp::Le => BinOp::Le,
                            _ => BinOp::Ge,
                        };
                        Some((first, &l[0], &r[0]))
                    }
                    _ => None,
                };
                let row = Expr::Binary(bop, self.boxed(left, x)?, self.boxed(right, x)?);
                match implied {
                    Some((first, a, b)) => {
                        let a = self.boxed(a, x)?;
                        let first = Expr::Binary(first, a, self.boxed(b, x)?);
                        Expr::Binary(BinOp::And, Box::new(first), Box::new(row))
                    }
                    None => row,
                }
            }
            // A row value: the expression engine's `ROW`, which is only
            // valid as an operand of a comparison or `IN` (1241 elsewhere).
            A::Tuple(items) => {
                let mut row = Vec::with_capacity(items.len());
                for item in items {
                    row.push(self.expr_in(item, x, false)?);
                }
                Expr::Func("ROW".into(), row)
            }
            // `d + INTERVAL n unit`, `INTERVAL n unit + d`, `d - INTERVAL n unit`.
            A::BinaryOp {
                left,
                op: op @ (BinaryOperator::Plus | BinaryOperator::Minus),
                right,
            } if matches!(&**right, A::Interval(_))
                || (*op == BinaryOperator::Plus && matches!(&**left, A::Interval(_))) =>
            {
                let (d, iv) = match (&**left, &**right) {
                    (_, A::Interval(iv)) => (&**left, iv),
                    (A::Interval(iv), _) => (&**right, iv),
                    _ => return Err(syntax_error()),
                };
                let d = self.expr_in(d, x, false)?;
                let (n, unit) = self.interval(iv, x)?;
                let name = if *op == BinaryOperator::Plus {
                    "DATE_ADD"
                } else {
                    "DATE_SUB"
                };
                Expr::Func(name.into(), vec![d, n, unit])
            }
            A::Interval(_) => return Err(syntax_error()),
            A::Extract { field, expr, .. } => {
                let unit = unit_keyword(field)?;
                Expr::Func("EXTRACT".into(), vec![unit, self.expr_in(expr, x, false)?])
            }
            A::MemberOf(m) => Expr::Func(
                "MEMBER OF".into(),
                vec![
                    self.expr_in(&m.value, x, false)?,
                    self.expr_in(&m.array, x, false)?,
                ],
            ),
            // `@v := e`: assigns user variable `v`, as each row reaches it.
            A::BinaryOp {
                left,
                op: BinaryOperator::Assignment,
                right,
            } if user_var(left).is_some() => Expr::Func(
                "SPRIG_SET_USER_VAR".into(),
                vec![
                    Expr::Keyword(user_var(left).unwrap_or_default()),
                    self.expr_in(right, x, false)?,
                ],
            ),
            // `doc->'$.path'` is `JSON_EXTRACT(doc, '$.path')`; `->>` also
            // unquotes.
            A::BinaryOp {
                left,
                op: op @ (BinaryOperator::Arrow | BinaryOperator::LongArrow),
                right,
            } => {
                let e = Expr::Func(
                    "JSON_EXTRACT".into(),
                    vec![
                        self.expr_in(left, x, false)?,
                        self.expr_in(right, x, false)?,
                    ],
                );
                if matches!(op, BinaryOperator::LongArrow) {
                    Expr::Func("JSON_UNQUOTE".into(), vec![e])
                } else {
                    e
                }
            }
            A::BinaryOp { left, op, right } => {
                let op = match op {
                    BinaryOperator::Plus => BinOp::Add,
                    BinaryOperator::Minus => BinOp::Sub,
                    BinaryOperator::Multiply => BinOp::Mul,
                    BinaryOperator::Divide => BinOp::Div,
                    BinaryOperator::Modulo => BinOp::Mod,
                    BinaryOperator::MyIntegerDivide => BinOp::IntDiv,
                    BinaryOperator::Gt => BinOp::Gt,
                    BinaryOperator::Lt => BinOp::Lt,
                    BinaryOperator::GtEq => BinOp::Ge,
                    BinaryOperator::LtEq => BinOp::Le,
                    BinaryOperator::Spaceship => BinOp::NullSafeEq,
                    BinaryOperator::Eq => BinOp::Eq,
                    BinaryOperator::NotEq => BinOp::Ne,
                    BinaryOperator::And => BinOp::And,
                    BinaryOperator::Or | BinaryOperator::StringConcat => BinOp::Or,
                    BinaryOperator::Xor => BinOp::Xor,
                    BinaryOperator::BitwiseOr => BinOp::BitOr,
                    BinaryOperator::BitwiseAnd => BinOp::BitAnd,
                    BinaryOperator::BitwiseXor => BinOp::BitXor,
                    BinaryOperator::PGBitwiseShiftLeft => BinOp::Shl,
                    BinaryOperator::PGBitwiseShiftRight => BinOp::Shr,
                    other => return Err(unsupported(&format!("the operator {other}"))),
                };
                let l = self.boxed(left, x)?;
                // `a AND b` reads `b` only where `a` isn't false, `a OR b`
                // only where `a` isn't true (SE1761).
                let pushed = match op {
                    BinOp::And => Some(Expr::IsTruth(l.clone(), Truth::False, true)),
                    BinOp::Or => Some(Expr::IsTruth(l.clone(), Truth::True, true)),
                    _ => None,
                };
                let r = self.guarded(pushed, x, |me, x| me.boxed(right, x))?;
                Expr::Binary(op, l, r)
            }
            A::IsNull(a) => Expr::IsNull(self.boxed(a, x)?, false),
            A::IsNotNull(a) => Expr::IsNull(self.boxed(a, x)?, true),
            A::IsTrue(a) => Expr::IsTruth(self.boxed(a, x)?, Truth::True, false),
            A::IsNotTrue(a) => Expr::IsTruth(self.boxed(a, x)?, Truth::True, true),
            A::IsFalse(a) => Expr::IsTruth(self.boxed(a, x)?, Truth::False, false),
            A::IsNotFalse(a) => Expr::IsTruth(self.boxed(a, x)?, Truth::False, true),
            A::IsUnknown(a) => Expr::IsTruth(self.boxed(a, x)?, Truth::Unknown, false),
            A::IsNotUnknown(a) => Expr::IsTruth(self.boxed(a, x)?, Truth::Unknown, true),
            A::IsNotDistinctFrom(a, b) => {
                let l = self.boxed(a, x)?;
                Expr::Binary(BinOp::NullSafeEq, l, self.boxed(b, x)?)
            }
            A::InList {
                expr,
                list,
                negated,
            } => {
                let a = self.boxed(expr, x)?;
                let mut items = Vec::with_capacity(list.len());
                for item in list {
                    items.push(self.expr_in(item, x, false)?);
                }
                Expr::In(a, items, *negated)
            }
            A::Between {
                expr,
                negated,
                low,
                high,
            } => {
                let a = self.boxed(expr, x)?;
                let lo = self.boxed(low, x)?;
                Expr::Between(a, lo, self.boxed(high, x)?, *negated)
            }
            A::Like {
                negated,
                any: false,
                expr,
                pattern,
                escape_char,
            } => {
                let a = self.boxed(expr, x)?;
                let p = self.boxed(pattern, x)?;
                let esc = match escape_char {
                    Some(c) => Some(self.boxed(c, x)?),
                    None => None,
                };
                Expr::Like(a, p, esc, *negated)
            }
            A::RLike {
                negated,
                expr,
                pattern,
                ..
            } => {
                let a = self.expr_in(expr, x, false)?;
                let p = self.expr_in(pattern, x, false)?;
                let m = Expr::Func("REGEXP".into(), vec![a, p]);
                if *negated { Expr::Not(Box::new(m)) } else { m }
            }
            A::Case {
                operand,
                conditions,
                else_result,
                ..
            } => {
                let operand = match operand {
                    Some(o) => Some(self.boxed(o, x)?),
                    None => None,
                };
                // A searched CASE reads each result only where its WHEN is
                // the first true one (SE1761): its subqueries run on those
                // rows alone. (A CASE with an operand compares as its own
                // type rules say: its results stay unguarded.)
                let searched = operand.is_none();
                let mut whens = Vec::with_capacity(conditions.len());
                let mut misses: Vec<Expr> = Vec::new();
                for w in conditions {
                    let before = exprs::and_all(misses.clone()).filter(|_| searched);
                    let c = self.guarded(before, x, |me, x| me.expr_in(&w.condition, x, false))?;
                    let taken = exprs::and_all(misses.iter().cloned().chain([Expr::IsTruth(
                        Box::new(c.clone()),
                        Truth::True,
                        false,
                    )]))
                    .filter(|_| searched);
                    let r = self.guarded(taken, x, |me, x| me.expr_in(&w.result, x, false))?;
                    misses.push(Expr::IsTruth(Box::new(c.clone()), Truth::True, true));
                    whens.push((c, r));
                }
                let otherwise = match else_result {
                    Some(o) => {
                        let rest = exprs::and_all(misses).filter(|_| searched);
                        Some(self.guarded(rest, x, |me, x| me.boxed(o, x))?)
                    }
                    None => None,
                };
                Expr::Case {
                    operand,
                    whens,
                    otherwise,
                }
            }
            A::Cast {
                kind: ast::CastKind::Cast,
                expr,
                data_type,
                format: None,
            } => {
                // The type's checks are the parse's: before the operand's.
                let target = cast_target(data_type, expr, self.maria())?;
                Expr::Cast(self.boxed(expr, x)?, target)
            }
            A::Convert {
                is_try: false,
                expr,
                data_type: Some(dt),
                charset: None,
                ..
            } => {
                let target = cast_target(dt, expr, self.maria())?;
                Expr::Cast(self.boxed(expr, x)?, target)
            }
            // `CONVERT(e USING cs)` to a UTF-8 character set (the
            // expression engine's strings), to `binary`, or to one of the
            // sets of SE1859; other character sets stay refused.
            A::Convert {
                is_try: false,
                expr,
                data_type: None,
                charset: Some(cs),
                ..
            } if {
                let n = object_name(cs)?.join(".").to_ascii_lowercase();
                // (SE1859) and the sets the engine holds since compat round 8.
                matches!(
                    n.as_str(),
                    "utf8mb4"
                        | "utf8mb3"
                        | "utf8"
                        | "binary"
                        | "latin1"
                        | "ascii"
                        | "utf16"
                        | "utf16le"
                        | "sjis"
                        | "cp932"
                        | "eucjpms"
                        | "koi8r"
                        | "latin7"
                )
            } =>
            {
                let cs = object_name(cs)?.join(".");
                if cs.eq_ignore_ascii_case("binary") {
                    Expr::Cast(self.boxed(expr, x)?, CastTarget::Binary(None))
                } else {
                    // The character set's own default collation, not the
                    // connection's.
                    Expr::Func(
                        "CONVERT_USING".into(),
                        vec![self.expr_in(expr, x, false)?, Expr::Keyword(cs)],
                    )
                }
            }
            A::Collate { expr, collation } => {
                let name = object_name(collation)?.join(".");
                let coll =
                    Collation::resolve(&name, self.session.persona.flavor()).ok_or_else(|| {
                        SqlError::new(1273, "HY000", format!("Unknown collation: '{name}'"))
                    })?;
                let l = name.to_ascii_lowercase();
                let mb3 = l.starts_with("utf8mb3_") || l.starts_with("utf8_");
                Expr::Collate(self.boxed(expr, x)?, coll, mb3)
            }
            A::Ceil { expr, .. } => Expr::Func("CEIL".into(), vec![self.expr_in(expr, x, false)?]),
            A::Floor { expr, .. } => {
                Expr::Func("FLOOR".into(), vec![self.expr_in(expr, x, false)?])
            }
            A::Position { expr, r#in } => {
                let sub = self.expr_in(expr, x, false)?;
                Expr::Func("LOCATE".into(), vec![sub, self.expr_in(r#in, x, false)?])
            }
            A::Substring {
                expr,
                substring_from,
                substring_for,
                ..
            } => {
                let mut args = vec![self.expr_in(expr, x, false)?];
                match (substring_from, substring_for) {
                    (Some(f), None) => args.push(self.expr_in(f, x, false)?),
                    (Some(f), Some(n)) => {
                        args.push(self.expr_in(f, x, false)?);
                        args.push(self.expr_in(n, x, false)?);
                    }
                    (None, Some(n)) => {
                        args.push(Expr::int(1));
                        args.push(self.expr_in(n, x, false)?);
                    }
                    (None, None) => return Err(SqlError::param_count("SUBSTRING")),
                }
                Expr::Func("SUBSTRING".into(), args)
            }
            A::Trim {
                trim_where,
                trim_what,
                expr,
                trim_characters: None,
            } => {
                let s = self.expr_in(expr, x, false)?;
                match trim_what {
                    None => {
                        let name = match trim_where {
                            Some(ast::TrimWhereField::Leading) => "LTRIM",
                            Some(ast::TrimWhereField::Trailing) => "RTRIM",
                            _ => "TRIM",
                        };
                        Expr::Func(name.into(), vec![s])
                    }
                    Some(what) => {
                        let name = match trim_where {
                            Some(ast::TrimWhereField::Leading) => "TRIM_LEADING",
                            Some(ast::TrimWhereField::Trailing) => "TRIM_TRAILING",
                            _ => "TRIM_BOTH",
                        };
                        Expr::Func(name.into(), vec![self.expr_in(what, x, false)?, s])
                    }
                }
            }
            A::Function(f) => self.function(f, x)?,
            A::MatchAgainst {
                columns,
                match_value,
                opt_search_modifier,
            } => self.match_against(columns, match_value, opt_search_modifier.as_ref(), x)?,
            A::Subquery(q) => self.scalar_subquery(q, x)?,
            A::InSubquery {
                expr,
                subquery,
                negated,
            } => {
                let a = self.boxed(expr, x)?;
                self.in_subquery(a, subquery, *negated, x)?
            }
            A::Exists { subquery, negated } => self.exists(subquery, *negated, x)?,
            A::AnyOp {
                left,
                compare_op,
                right,
                ..
            } => self.quantified(left, compare_op, right, false, x)?,
            A::AllOp {
                left,
                compare_op,
                right,
            } => self.quantified(left, compare_op, right, true, x)?,
            other => return Err(unsupported(&other.to_string())),
        })
    }

    fn function(&mut self, f: &ast::Function, x: &mut ExprCx<'_, '_>) -> Result<Expr> {
        let name = object_name(&f.name)?.join(".").to_ascii_uppercase();
        if f.filter.is_some() || !f.within_group.is_empty() {
            return Err(unsupported(&format!("{name} with FILTER or WITHIN GROUP")));
        }
        let (args, distinct, clauses): (&[ast::FunctionArg], bool, &[ast::FunctionArgumentClause]) =
            match &f.args {
                ast::FunctionArguments::None => (&[], false, &[]),
                ast::FunctionArguments::List(l) => (
                    &l.args,
                    l.duplicate_treatment == Some(ast::DuplicateTreatment::Distinct),
                    &l.clauses,
                ),
                ast::FunctionArguments::Subquery(_) => {
                    return Err(unsupported(&format!("{name} of a subquery")));
                }
            };
        if let Some(over) = &f.over {
            return self.window_fn(&name, args, distinct, clauses, over, x);
        }
        if matches!(name.as_str(), "JSON_ARRAYAGG" | "JSON_OBJECTAGG") {
            let e = self.json_agg(&name, args, distinct, clauses)?;
            return self.expr_in(&e, x, false);
        }
        if let Some(kind) = agg_kind(&name) {
            return self.aggregate(&name, kind, args, distinct, clauses, x);
        }
        if name == "JSON_VALUE"
            && !distinct
            && let [ast::FunctionArgumentClause::JsonReturningClause(r)] = clauses
        {
            return self.json_value_returning(args, &r.data_type, x);
        }
        if distinct || !clauses.is_empty() {
            return Err(unsupported(&format!("{name} with these arguments")));
        }
        if matches!(
            name.as_str(),
            "NEXTVAL" | "LASTVAL" | "SETVAL" | "SPRIG_SEQUENCE_STATE"
        ) {
            if self.maria() {
                return self.sequence_call(&name, args, x);
            }
            // MySQL has no sequences: a stored function of that name.
            let written = object_name(&f.name)?.join(".");
            let db = self.catalog.default_schema().unwrap_or_default();
            return Err(SqlError::new(
                1305,
                "42000",
                format!("FUNCTION {db}.{written} does not exist"),
            ));
        }
        // MariaDB has no such function: its 1305, named in the current
        // database (SE1286).
        if self.maria()
            && sprig_exec::error::MYSQL_ONLY_FUNCTIONS
                .iter()
                .any(|f| f.eq_ignore_ascii_case(&name))
        {
            let written = object_name(&f.name)?.join(".");
            return Err(SqlError::new(
                1305,
                "42000",
                match self.catalog.default_schema() {
                    Some(db) => format!("FUNCTION {db}.{written} does not exist"),
                    None => format!("FUNCTION {written} does not exist"),
                },
            ));
        }
        if let Some(e) = self.unit_call(&name, args, x)? {
            return Ok(e);
        }
        let mut out: Vec<Expr> = Vec::with_capacity(args.len());
        for (i, a) in args.iter().enumerate() {
            match a {
                ast::FunctionArg::Unnamed(ast::FunctionArgExpr::Expr(e)) => {
                    // The arguments a function reads only on some rows:
                    // their per-row subqueries run on those rows alone
                    // (SE1761).
                    let pushed = match (name.as_str(), i) {
                        ("IF", 1) => {
                            Some(Expr::IsTruth(Box::new(out[0].clone()), Truth::True, false))
                        }
                        ("IF", 2) => {
                            Some(Expr::IsTruth(Box::new(out[0].clone()), Truth::True, true))
                        }
                        ("IFNULL" | "NVL" | "COALESCE", 1..) => exprs::and_all(
                            out.iter().map(|p| Expr::IsNull(Box::new(p.clone()), false)),
                        ),
                        _ => None,
                    };
                    out.push(self.guarded(pushed, x, |me, x| me.expr_in(e, x, false))?);
                }
                _ => return Err(unsupported(&format!("{name} with these arguments"))),
            }
        }
        // MariaDB's `VEC_DISTANCE(a, b)` is the distance of the vector
        // index on its column argument; with none, the expression engine
        // refuses it (4206).
        if name == "VEC_DISTANCE"
            && let Some(f) = self.vector_distance(&out, x)
        {
            return Ok(Expr::Func(f.to_owned(), out));
        }
        Ok(Expr::Func(name, out))
    }

    /// The distance function of the vector index on the first argument of
    /// `args` that is a column of a stored table of this block, read
    /// directly or through a view or derived table that passes the column
    /// on unchanged (MariaDB 11.8 resolves those too; a recursive common
    /// table expression's column it doesn't, nor do we).
    fn vector_distance(&self, args: &[Expr], x: &ExprCx<'_, '_>) -> Option<&'static str> {
        args.iter().find_map(|a| {
            let Expr::Column(c) = a else {
                return None;
            };
            self.vector_of(x.scope.rels, c.slot, 0)
        })
    }

    /// The distance function of the vector index behind slot `slot` of
    /// the items `rels`.
    fn vector_of(&self, rels: &[Rel], slot: usize, depth: usize) -> Option<&'static str> {
        if depth > 32 {
            return None;
        }
        let rel = rels
            .iter()
            .find(|r| slot >= r.base && slot < r.base + r.width)?;
        match &rel.kind {
            RelKind::Table(t) => {
                let col = t.columns.get(slot - rel.base)?;
                self.catalog.vector_distance(&t.schema, &t.name, &col.name)
            }
            RelKind::Derived(d) => {
                let block = d.block.borrow();
                let b = block.as_ref()?;
                let Expr::Column(c) = &b.items.get(slot - rel.base)?.expr else {
                    return None;
                };
                self.vector_of(&b.rels, c.slot, depth + 1)
            }
            RelKind::JsonTable(_) | RelKind::Lateral(_) => None,
        }
    }

    /// `JSON_VALUE(doc, path RETURNING type)`: MySQL's, with the type
    /// passed on as a keyword (`RETURNING SIGNED`, `RETURNING
    /// DECIMAL(5,2)`, ...). MariaDB has no `RETURNING`: a syntax error.
    fn json_value_returning(
        &mut self,
        args: &[ast::FunctionArg],
        dt: &ast::DataType,
        x: &mut ExprCx<'_, '_>,
    ) -> Result<Expr> {
        use ast::DataType as D;
        if self.maria() {
            return Err(SqlError::new(
                1064,
                "42000",
                format!(
                    "You have an error in your SQL syntax; check the manual that corresponds to \
                     your MariaDB server version for the right syntax to use near 'RETURNING {dt})' \
                     at line 1"
                ),
            ));
        }
        let len = |l: &Option<ast::CharacterLength>| match l {
            Some(ast::CharacterLength::IntegerLength { length, .. }) => format!("({length})"),
            _ => String::new(),
        };
        let fsp = |f: &Option<u64>| format!("({})", f.unwrap_or(0).min(6));
        let kw = match dt {
            D::Signed | D::SignedInteger | D::Int(_) | D::Integer(_) | D::BigInt(_) => {
                "SIGNED".to_owned()
            }
            D::Unsigned | D::UnsignedInteger => "UNSIGNED".to_owned(),
            D::Decimal(info) | D::Dec(info) | D::Numeric(info) => match info {
                ast::ExactNumberInfo::None => "DECIMAL".to_owned(),
                ast::ExactNumberInfo::Precision(p) => format!("DECIMAL({p})"),
                ast::ExactNumberInfo::PrecisionAndScale(p, sc) => format!("DECIMAL({p},{sc})"),
            },
            D::Double(_) | D::Real => "DOUBLE".to_owned(),
            D::Float(_) => "FLOAT".to_owned(),
            D::Char(l) | D::Character(l) | D::Varchar(l) => format!("CHAR{}", len(l)),
            D::Binary(l) => match l {
                Some(n) => format!("BINARY({n})"),
                None => "BINARY".to_owned(),
            },
            D::Date => "DATE".to_owned(),
            D::Time(f, _) => format!("TIME{}", fsp(f)),
            D::Datetime(f) => format!("DATETIME{}", fsp(f)),
            D::Custom(n, _) if n.to_string().eq_ignore_ascii_case("YEAR") => "YEAR".to_owned(),
            D::JSON => "JSON".to_owned(),
            other => return Err(unsupported(&format!("JSON_VALUE RETURNING {other}"))),
        };
        let mut out = Vec::with_capacity(3);
        for a in args {
            match a {
                ast::FunctionArg::Unnamed(ast::FunctionArgExpr::Expr(e)) => {
                    out.push(self.expr_in(e, x, false)?);
                }
                _ => return Err(unsupported("JSON_VALUE with these arguments")),
            }
        }
        if out.len() != 2 {
            return Err(SqlError::param_count("json_value"));
        }
        out.push(Expr::Keyword(format!("RETURNING {kw}")));
        Ok(Expr::Func("JSON_VALUE".to_owned(), out))
    }

    /// A sequence function (MariaDB): its first argument names the
    /// sequence, passed on as the sequence's identity.
    fn sequence_call(
        &mut self,
        name: &str,
        args: &[ast::FunctionArg],
        x: &mut ExprCx<'_, '_>,
    ) -> Result<Expr> {
        let lower = name.to_ascii_lowercase();
        let (first, rest) = args
            .split_first()
            .ok_or_else(|| SqlError::param_count(&lower))?;
        let named = match first {
            ast::FunctionArg::Unnamed(ast::FunctionArgExpr::Expr(e)) => match e {
                ast::Expr::Identifier(i) => Some((None, i.value.clone())),
                ast::Expr::CompoundIdentifier(p) if p.len() == 2 => {
                    Some((Some(p[0].value.clone()), p[1].value.clone()))
                }
                _ => None,
            },
            _ => None,
        };
        let Some((schema, seq)) = named else {
            return Err(SqlError::new(
                1064,
                "42000",
                format!("You have an error in your SQL syntax; {lower} takes a sequence name"),
            ));
        };
        let schema = match schema {
            Some(s) => s,
            None => self
                .catalog
                .default_schema()
                .ok_or_else(|| SqlError::new(1046, "3D000", "No database selected"))?,
        };
        let id = self.catalog.sequence(&schema, &seq)?;
        let mut out = vec![Expr::Keyword(id)];
        for a in rest {
            match a {
                ast::FunctionArg::Unnamed(ast::FunctionArgExpr::Expr(e)) => {
                    if name == "SPRIG_SEQUENCE_STATE" {
                        if let ast::Expr::Value(v) = e
                            && let ast::Value::Number(n, _) = &v.value
                        {
                            out.push(Expr::Int(n.clone()));
                            continue;
                        }
                        return Err(unsupported("a sequence field"));
                    }
                    out.push(self.expr_in(e, x, false)?);
                }
                _ => return Err(unsupported(&format!("{name} with these arguments"))),
            }
        }
        Ok(Expr::Func(name.to_owned(), out))
    }

    /// A window function call: resolved into the block's window list and
    /// read back through its slot.
    fn window_fn(
        &mut self,
        name: &str,
        args: &[ast::FunctionArg],
        distinct: bool,
        clauses: &[ast::FunctionArgumentClause],
        over: &ast::WindowType,
        x: &mut ExprCx<'_, '_>,
    ) -> Result<Expr> {
        let maria = self.maria();
        let lower = name.to_ascii_lowercase();
        if x.windows.is_none() || x.in_agg {
            return Err(if maria {
                SqlError::new(
                    4015,
                    "HY000",
                    "Window function is allowed only in SELECT list and ORDER BY clause",
                )
            } else {
                SqlError::new(
                    3593,
                    "HY000",
                    format!("You cannot use the window function '{lower}' in this context.'"),
                )
            });
        }
        if distinct || !clauses.is_empty() {
            return Err(unsupported(&format!(
                "{name} with DISTINCT or a clause in a window"
            )));
        }
        let func = match name {
            "ROW_NUMBER" => WinFn::RowNumber,
            "RANK" => WinFn::Rank,
            "DENSE_RANK" => WinFn::DenseRank,
            "PERCENT_RANK" => WinFn::PercentRank,
            "CUME_DIST" => WinFn::CumeDist,
            "NTILE" => WinFn::Ntile,
            "LAG" => WinFn::Lag,
            "LEAD" => WinFn::Lead,
            "FIRST_VALUE" => WinFn::FirstValue,
            "LAST_VALUE" => WinFn::LastValue,
            "NTH_VALUE" => WinFn::NthValue,
            other => match agg_kind(other) {
                Some(
                    k
                    @ (AggKind::Count | AggKind::Sum | AggKind::Avg | AggKind::Min | AggKind::Max),
                ) => WinFn::Agg(k),
                _ => return Err(unsupported(&format!("{name} as a window function"))),
            },
        };
        let (lo, hi) = match func {
            WinFn::RowNumber
            | WinFn::Rank
            | WinFn::DenseRank
            | WinFn::PercentRank
            | WinFn::CumeDist => (0, 0),
            WinFn::Ntile | WinFn::FirstValue | WinFn::LastValue | WinFn::Agg(_) => (1, 1),
            WinFn::Lag | WinFn::Lead => (1, if maria { 2 } else { 3 }),
            WinFn::NthValue => (2, 2),
        };
        // `COUNT(*)`.
        let star = matches!(
            args,
            [ast::FunctionArg::Unnamed(ast::FunctionArgExpr::Wildcard)]
        );
        if star && func != WinFn::Agg(AggKind::Count) {
            return Err(unsupported(&format!("{name}(*)")));
        }
        if !star && (args.len() < lo || args.len() > hi) {
            return Err(SqlError::param_count(name));
        }
        // The window: a named one, possibly extended.
        let (partition_ast, order_ast, frame_ast) = window_of(over, x.named).map_err(|e| {
            if maria && e.code == 3579 {
                let n = e.message.split('\'').nth(1).unwrap_or_default();
                SqlError::new(
                    4009,
                    "HY000",
                    format!("Window specification with name '{n}' is not defined"),
                )
            } else {
                e
            }
        })?;
        let saved = x.windows.take();
        let resolved = self.window_parts(args, star, &partition_ast, &order_ast, x);
        x.windows = saved;
        let (mut wargs, partition, order) = resolved?;
        let ordered = !order.is_empty();
        if maria
            && !ordered
            && matches!(
                func,
                WinFn::Rank
                    | WinFn::DenseRank
                    | WinFn::PercentRank
                    | WinFn::CumeDist
                    | WinFn::Ntile
                    | WinFn::Lag
                    | WinFn::Lead
            )
        {
            return Err(SqlError::new(
                4018,
                "HY000",
                format!("No order list in window specification for '{lower}'"),
            ));
        }
        let (frame, range) = match &frame_ast {
            None => (sprig_exec::ops::Frame::default_for(ordered), [None, None]),
            Some(f) => {
                let name = match over {
                    ast::WindowType::NamedWindow(n) => n.value.clone(),
                    ast::WindowType::WindowSpec(_) => "<unnamed window>".to_owned(),
                };
                let saved = x.windows.take();
                let r = self.frame_of(f, &order_ast, &order, &name, x);
                x.windows = saved;
                r?
            }
        };
        let count_ty = ExprType::int(21, !maria);
        let ty = match func {
            WinFn::RowNumber | WinFn::Rank | WinFn::DenseRank | WinFn::Ntile => count_ty,
            WinFn::PercentRank | WinFn::CumeDist => {
                if maria {
                    ExprType {
                        dec: 10,
                        len: 17,
                        ..ExprType::double()
                    }
                    .nullable()
                } else {
                    ExprType::double()
                }
            }
            WinFn::Lag | WinFn::Lead | WinFn::FirstValue | WinFn::LastValue | WinFn::NthValue => {
                self.type_of(&wargs[0])?.nullable()
            }
            WinFn::Agg(k) => {
                let arg = match wargs.first() {
                    Some(a) => Some(compile(a, &self.session)?),
                    None => None,
                };
                let kind = if star { AggKind::CountStar } else { k };
                *Aggregate::new(kind, arg, false, &self.session)?.ty()
            }
        };
        let func = if star {
            WinFn::Agg(AggKind::CountStar)
        } else {
            func
        };
        if star {
            wargs.clear();
        }
        let Some(list) = x.windows.as_deref_mut() else {
            return Err(unsupported("a window function here"));
        };
        list.push(WinSpec {
            func,
            args: wargs,
            partition,
            order,
            frame,
            range,
            ty,
        });
        Ok(slot_ref(WIN_BASE + list.len() - 1, &lower, &ty))
    }

    /// The arguments, partition and order of a window function.
    fn window_parts(
        &mut self,
        args: &[ast::FunctionArg],
        star: bool,
        partition: &[ast::Expr],
        order: &[ast::OrderByExpr],
        x: &mut ExprCx<'_, '_>,
    ) -> Result<(Vec<Expr>, Vec<Expr>, Vec<(Expr, bool)>)> {
        let mut wargs = Vec::new();
        if !star {
            for a in args {
                match a {
                    ast::FunctionArg::Unnamed(ast::FunctionArgExpr::Expr(e)) => {
                        wargs.push(self.expr_in(e, x, false)?);
                    }
                    _ => return Err(unsupported("these window function arguments")),
                }
            }
        }
        let mut parts = Vec::with_capacity(partition.len());
        for p in partition {
            parts.push(self.expr_in(p, x, false)?);
        }
        let mut ord = Vec::with_capacity(order.len());
        for o in order {
            if o.with_fill.is_some() || o.options.nulls_first.is_some() {
                return Err(unsupported("this window ORDER BY option"));
            }
            let desc = o.options.sort == Some(ast::OrderBySort::Desc);
            ord.push((self.expr_in(&o.expr, x, false)?, desc));
        }
        Ok((wargs, parts, ord))
    }

    /// A frame clause: `ROWS` with row counts, or `RANGE` with
    /// `UNBOUNDED`, `CURRENT ROW` and offset bounds (`n PRECEDING`, and
    /// on MySQL `INTERVAL n unit PRECEDING` over a temporal key). An
    /// offset bound of a `RANGE` frame comes back as the expression of the
    /// order key's value it reaches from the current row; the window's
    /// order is `order_ast` (as written) and `order` (resolved), `name`
    /// its name in MySQL's errors.
    fn frame_of(
        &mut self,
        f: &ast::WindowFrame,
        order_ast: &[ast::OrderByExpr],
        order: &[(Expr, bool)],
        name: &str,
        x: &mut ExprCx<'_, '_>,
    ) -> Result<(sprig_exec::ops::Frame, [Option<Expr>; 2])> {
        use sprig_exec::ops::FrameBound as B;
        let rows = match f.units {
            ast::WindowFrameUnits::Rows => true,
            ast::WindowFrameUnits::Range => false,
            ast::WindowFrameUnits::Groups => return Err(unsupported("GROUPS frames")),
        };
        let maria = self.maria();
        let mut range: [Option<Expr>; 2] = [None, None];
        let ends = [Some(&f.start_bound), f.end_bound.as_ref()];
        for (k, b) in ends.into_iter().enumerate().filter(|_| !rows) {
            let (e, preceding) = match b {
                Some(ast::WindowFrameBound::Preceding(Some(e))) => (e, true),
                Some(ast::WindowFrameBound::Following(Some(e))) => (e, false),
                _ => continue,
            };
            range[k] = Some(self.range_bound(e, preceding, order_ast, order, name, maria, x)?);
        }
        let mut bound = |b: &ast::WindowFrameBound| -> Result<B> {
            Ok(match b {
                ast::WindowFrameBound::CurrentRow => B::CurrentRow,
                ast::WindowFrameBound::Preceding(None) => B::UnboundedPreceding,
                ast::WindowFrameBound::Following(None) => B::UnboundedFollowing,
                ast::WindowFrameBound::Preceding(Some(_))
                | ast::WindowFrameBound::Following(Some(_))
                    if !rows =>
                {
                    B::Value
                }
                ast::WindowFrameBound::Preceding(Some(e))
                | ast::WindowFrameBound::Following(Some(e)) => {
                    let scope = Scope {
                        rels: &[],
                        star: &[],
                        visible: 0..0,
                        outer: None,
                    };
                    let n = self.const_u64(e, &scope)?;
                    if matches!(b, ast::WindowFrameBound::Preceding(_)) {
                        B::Preceding(n)
                    } else {
                        B::Following(n)
                    }
                }
            })
        };
        let start = bound(&f.start_bound)?;
        let end = match &f.end_bound {
            Some(e) => bound(e)?,
            None => B::CurrentRow,
        };
        Ok((sprig_exec::ops::Frame { rows, start, end }, range))
    }

    /// The value a `RANGE` frame's offset bound `e` (`PRECEDING` when
    /// `preceding`) reaches from the current row: `key - e` or `key + e`
    /// in the window's order (a descending order turns it round). Refused
    /// as each server refuses it: one order key of a numeric type (MySQL:
    /// or a temporal one with an `INTERVAL` bound), a constant offset that
    /// isn't negative.
    #[allow(clippy::too_many_arguments)] // the frame's parts
    fn range_bound(
        &mut self,
        e: &ast::Expr,
        preceding: bool,
        order_ast: &[ast::OrderByExpr],
        order: &[(Expr, bool)],
        name: &str,
        maria: bool,
        x: &mut ExprCx<'_, '_>,
    ) -> Result<Expr> {
        let one_key = || {
            if maria {
                SqlError::new(
                    4019,
                    "HY000",
                    "RANGE-type frame requires ORDER BY clause with single sort key",
                )
            } else {
                SqlError::new(
                    3587,
                    "HY000",
                    format!(
                        "Window '{name}' with RANGE N PRECEDING/FOLLOWING frame requires exactly \
                         one ORDER BY expression, of numeric or temporal type"
                    ),
                )
            }
        };
        let ([key_ast], [(key, desc)]) = (order_ast, order) else {
            return Err(one_key());
        };
        let interval = matches!(e, ast::Expr::Interval(_));
        if maria && interval {
            return Err(syntax_error());
        }
        use sprig_exec::types::Kind;
        let kind = self.type_of(key)?.kind;
        let temporal = matches!(
            kind,
            Kind::Date | Kind::Time | Kind::DateTime | Kind::Timestamp
        );
        let numeric = matches!(
            kind,
            Kind::Int | Kind::Decimal | Kind::Double | Kind::Float | Kind::Year | Kind::Bit
        );
        if maria && !numeric {
            return Err(SqlError::new(
                4021,
                "HY000",
                "Numeric datatype is required for RANGE-type frame",
            ));
        }
        if !numeric && !temporal {
            return Err(one_key());
        }
        if temporal && !interval {
            return Err(SqlError::new(
                3588,
                "HY000",
                format!(
                    "Window '{name}' with RANGE frame has ORDER BY expression of datetime type. \
                     Only INTERVAL bound value allowed."
                ),
            ));
        }
        if numeric && interval {
            return Err(SqlError::new(
                3589,
                "HY000",
                format!(
                    "Window '{name}' with RANGE frame has ORDER BY expression of numeric type, \
                     INTERVAL bound value not allowed."
                ),
            ));
        }
        // A constant, not negative.
        if !interval {
            let scope = Scope {
                rels: &[],
                star: &[],
                visible: 0..0,
                outer: None,
            };
            let mut cx = ExprCx::new(&scope, Clause::Where);
            let n = self.expr(e, &mut cx)?;
            if !exprs::is_const(&n) {
                return Err(syntax_error());
            }
            let c = compile(&n, &self.session)?;
            let mut ctx = sprig_exec::Ctx::new(&self.session);
            let negative = match c.eval(&mut ctx, &[])? {
                Value::Null => true,
                Value::Int(i) => i < 0,
                Value::Decimal(d) => d.is_negative(),
                Value::Double(d) => d < 0.0,
                Value::Float(f) => f < 0.0,
                _ => false,
            };
            if negative {
                return Err(syntax_error());
            }
        }
        let minus = preceding != *desc;
        let op = if minus {
            ast::BinaryOperator::Minus
        } else {
            ast::BinaryOperator::Plus
        };
        let at = ast::Expr::BinaryOp {
            left: Box::new(ast::Expr::Nested(Box::new(key_ast.expr.clone()))),
            op,
            right: Box::new(e.clone()),
        };
        self.expr_in(&at, x, false)
    }

    /// `INTERVAL n unit`: the amount and the unit as a keyword.
    fn interval(&mut self, iv: &ast::Interval, x: &mut ExprCx<'_, '_>) -> Result<(Expr, Expr)> {
        if iv.last_field.is_some()
            || iv.leading_precision.is_some()
            || iv.fractional_seconds_precision.is_some()
        {
            return Err(syntax_error());
        }
        let unit = unit_keyword(iv.leading_field.as_ref().ok_or_else(syntax_error)?)?;
        Ok((self.expr_in(&iv.value, x, false)?, unit))
    }

    /// The date and time functions that take an interval or a unit:
    /// `DATE_ADD(d, INTERVAL n unit)` (and `DATE_SUB`, `ADDDATE`, `SUBDATE`),
    /// `TIMESTAMPADD(unit, n, d)`, `TIMESTAMPDIFF(unit, a, b)`. `None` for
    /// any other call.
    fn unit_call(
        &mut self,
        name: &str,
        args: &[ast::FunctionArg],
        x: &mut ExprCx<'_, '_>,
    ) -> Result<Option<Expr>> {
        let plain = |a: &'_ ast::FunctionArg| match a {
            ast::FunctionArg::Unnamed(ast::FunctionArgExpr::Expr(e)) => Some(e.clone()),
            _ => None,
        };
        let args: Vec<ast::Expr> = match args.iter().map(plain).collect::<Option<Vec<_>>>() {
            Some(a) => a,
            None => return Ok(None),
        };
        Ok(Some(match name {
            "DATE_ADD" | "DATE_SUB" | "ADDDATE" | "SUBDATE" => match args.as_slice() {
                [d, ast::Expr::Interval(iv)] => {
                    let d = self.expr_in(d, x, false)?;
                    let (n, unit) = self.interval(iv, x)?;
                    Expr::Func(name.into(), vec![d, n, unit])
                }
                // `ADDDATE(d, n)`: days.
                [d, n] if matches!(name, "ADDDATE" | "SUBDATE") => {
                    let d = self.expr_in(d, x, false)?;
                    let n = self.expr_in(n, x, false)?;
                    Expr::Func(name.into(), vec![d, n, Expr::Keyword("DAY".into())])
                }
                _ => return Err(syntax_error()),
            },
            "TIMESTAMPADD" | "TIMESTAMPDIFF" => match args.as_slice() {
                [u, a, b] => {
                    let unit = match u {
                        ast::Expr::Identifier(i) if i.quote_style.is_none() => {
                            let up = i.value.to_ascii_uppercase();
                            let up = up.strip_prefix("SQL_TSI_").unwrap_or(&up).to_owned();
                            if !TIMESTAMP_UNITS.contains(&up.as_str()) {
                                return Err(syntax_error());
                            }
                            Expr::Keyword(up)
                        }
                        _ => return Err(syntax_error()),
                    };
                    let a = self.expr_in(a, x, false)?;
                    let b = self.expr_in(b, x, false)?;
                    Expr::Func(name.into(), vec![unit, a, b])
                }
                _ => return Err(SqlError::param_count(name)),
            },
            _ => return Ok(None),
        }))
    }

    /// A name an enclosing block answered, while a dependent subquery is
    /// resolved: recorded for the subquery whose block it is, and read as
    /// a typed `NULL` meanwhile. `None` when no dependent subquery is
    /// being resolved across that block. `seen`: the enclosing scopes
    /// walked, the answering one last.
    fn recorded(&mut self, parts: &[&str], e: &Expr, seen: &[*const ()]) -> Result<Option<Expr>> {
        if self.recording.is_empty() {
            return Ok(None);
        }
        let at = seen.last().copied();
        let mut crossed = false;
        let mut owned = false;
        for r in &mut self.recording {
            if !seen.contains(&r.boundary) {
                continue;
            }
            crossed = true;
            if Some(r.boundary) == at {
                owned = true;
                let key: Vec<String> = parts.iter().map(|p| p.to_ascii_lowercase()).collect();
                if !r.uses.iter().any(|(k, _)| *k == key) {
                    r.uses.push((key, e.clone()));
                }
            }
        }
        if !crossed {
            return Ok(None);
        }
        if !owned {
            return Err(unsupported("a subquery that reads a query two levels out"));
        }
        let ty = self.type_of(e)?.nullable();
        Ok(Some(Expr::Typed(Box::new((Value::Null, ty)))))
    }

    /// A subquery that reads its outer block in a way no other path
    /// covers: planned again for each combination of the outer values it
    /// reads (see [`crate::dependent`]).
    fn dependent(
        &mut self,
        q: &ast::Query,
        kind: DepKind,
        lhs: Option<Expr>,
        x: &mut ExprCx<'_, '_>,
    ) -> Result<Expr> {
        let Some(catalog) = self.catalog.shared() else {
            return Err(unsupported("a subquery that reads its outer query here"));
        };
        self.recording.push(Recording {
            boundary: scope_id(x.scope),
            uses: Vec::new(),
        });
        let planned = self.query(q, Some(x.scope), "DEPENDENT SUBQUERY");
        let rec = self.recording.pop();
        let planned = planned?;
        let uses = rec.map(|r| r.uses).unwrap_or_default();
        let one_column = |n: usize| {
            SqlError::new(
                1241,
                "21000",
                format!("Operand should contain {n} column(s)"),
            )
        };
        let width = planned.types.len();
        if width != 1 && !matches!(kind, DepKind::Exists { .. }) {
            return Err(one_column(1));
        }
        let inner_ty = planned.types.first().copied();
        let mut keys: Vec<(Expr, Expr)> = Vec::with_capacity(uses.len() + 1);
        let mut key_types = Vec::with_capacity(uses.len() + 1);
        let mut names = Vec::with_capacity(uses.len());
        for (n, e) in uses {
            key_types.push(self.type_of(&e)?);
            keys.push((e, Expr::Null));
            names.push(n);
        }
        let maria = self.maria();
        let ty = match kind {
            DepKind::Scalar => inner_ty.map_or_else(ExprType::boolean, |t| {
                let mut t = t.nullable();
                // A subquery's string is shown without a fixed scale.
                if t.kind == sprig_exec::Kind::Str {
                    t.dec = self.session.persona.not_fixed_dec();
                }
                t
            }),
            DepKind::Exists { .. } => truth_type(maria, 1, false),
            DepKind::In { negated } => {
                let Some(l) = lhs else {
                    return Err(unsupported("IN without its left side"));
                };
                let lt = self.type_of(&l)?;
                let probe = Expr::In(
                    Box::new(Expr::Typed(Box::new((Value::Null, lt)))),
                    vec![Expr::Typed(Box::new((Value::Null, inner_ty.unwrap_or(lt))))],
                    negated,
                );
                key_types.push(lt);
                keys.push((l, Expr::Null));
                self.type_of(&probe)?;
                truth_type(maria, if maria { 21 } else { 1 }, true)
            }
            DepKind::Quantified { op, .. } => {
                let Some(l) = lhs else {
                    return Err(unsupported("ANY or ALL without its left side"));
                };
                let lt = self.type_of(&l)?;
                let probe = Expr::Binary(
                    op,
                    Box::new(Expr::Typed(Box::new((Value::Null, lt)))),
                    Box::new(Expr::Typed(Box::new((Value::Null, inner_ty.unwrap_or(lt))))),
                );
                key_types.push(lt);
                keys.push((l, Expr::Null));
                self.type_of(&probe)?;
                truth_type(maria, 1, true)
            }
        };
        let spec = DepSpec {
            query: Rc::new(q.clone()),
            names,
            key_types,
            kind,
            ty,
            inner_ty,
            catalog,
            storage: self.storage.clone(),
            session: self.session.clone(),
            options: self.options.clone(),
            memory: self.memory.clone(),
            ctes: self.ctes.clone(),
            parent: self.bound_outer.clone(),
        };
        let guard = x.guard();
        let Some(applies) = x.applies.as_deref_mut() else {
            return Err(unsupported("a subquery that reads its outer query here"));
        };
        applies.push(Apply {
            guard,
            rel: None,
            keys,
            filters: Vec::new(),
            aggs: Vec::new(),
            grouped: false,
            item: Expr::Null,
            first_by: Vec::new(),
            ty,
            id: planned.id,
            dep: Some(Rc::new(spec)),
        });
        Ok(slot_ref(SUBQ_BASE + applies.len() - 1, "subquery", &ty))
    }

    /// `JSON_ARRAYAGG(x)` and `JSON_OBJECTAGG(k, v)` as a `GROUP_CONCAT`
    /// of each row's JSON text: MariaDB's text as it builds it (`[1,null]`,
    /// `{"a":1, "a":2}`, rows with a `NULL` key left out, `DISTINCT` and
    /// `ORDER BY` allowed); on MySQL the document read back, so it prints
    /// and keeps duplicate keys as MySQL does (`[1, null]`, last key wins,
    /// 3158 for a `NULL` key). Like MariaDB's own, the text is bounded by
    /// `group_concat_max_len`.
    fn json_agg(
        &mut self,
        name: &str,
        args: &[ast::FunctionArg],
        distinct: bool,
        clauses: &[ast::FunctionArgumentClause],
    ) -> Result<ast::Expr> {
        let maria = self.maria();
        let mut texts = Vec::with_capacity(args.len());
        for a in args {
            match a {
                ast::FunctionArg::Unnamed(ast::FunctionArgExpr::Expr(e)) => {
                    texts.push(e.to_string());
                }
                _ => return Err(unsupported(&format!("{name} with these arguments"))),
            }
        }
        let object = name == "JSON_OBJECTAGG";
        if texts.len() != if object { 2 } else { 1 } {
            return Err(SqlError::new(
                1582,
                "42000",
                // As MariaDB names it (MySQL's grammar refuses it first).
                format!("Incorrect parameter count in the call to native function '{name}'"),
            ));
        }
        let mut order = String::new();
        for c in clauses {
            match c {
                ast::FunctionArgumentClause::OrderBy(keys) if maria && !object => {
                    let keys: Vec<String> = keys.iter().map(ToString::to_string).collect();
                    order = format!(" ORDER BY {}", keys.join(", "));
                }
                ast::FunctionArgumentClause::Limit(_) | ast::FunctionArgumentClause::OrderBy(_)
                    if !maria =>
                {
                    return Err(syntax_error());
                }
                _ => return Err(unsupported(&format!("{name} with this clause"))),
            }
        }
        if (distinct && (!maria || object)) || texts.iter().any(|t| t.contains('?')) {
            return Err(if distinct && !maria {
                syntax_error()
            } else {
                unsupported(&format!("{name} with these arguments"))
            });
        }
        let inner = |j: &str| format!("SUBSTRING({j}, 2, CHAR_LENGTH({j}) - 2)");
        let d = if distinct { "DISTINCT " } else { "" };
        let sql = match (object, maria) {
            (false, true) => format!(
                "CONCAT('[', GROUP_CONCAT({d}{}{order} SEPARATOR ','), ']')",
                inner(&format!("JSON_ARRAY({})", texts[0]))
            ),
            (false, false) => format!(
                "JSON_EXTRACT(CONCAT('[', GROUP_CONCAT({} SEPARATOR ','), ']'), '$')",
                inner(&format!("JSON_ARRAY({})", texts[0]))
            ),
            (true, true) => format!(
                "CONCAT('{{', GROUP_CONCAT(IF(({k}) IS NULL, NULL, CONCAT(JSON_QUOTE(CONCAT({k})), ':', {v})) SEPARATOR ', '), '}}')",
                k = texts[0],
                v = inner(&format!("JSON_ARRAY({})", texts[1]))
            ),
            (true, false) => format!(
                "JSON_EXTRACT(CONCAT('{{', GROUP_CONCAT({} SEPARATOR ','), '}}'), '$')",
                inner(&format!("JSON_OBJECT({}, {})", texts[0], texts[1]))
            ),
        };
        sqlparser::parser::Parser::new(&crate::dialect::SprigMySql)
            .try_with_sql(&sql)
            .and_then(|mut p| p.parse_expr())
            .map_err(|_| unsupported(name))
    }

    fn aggregate(
        &mut self,
        name: &str,
        kind: AggKind,
        args: &[ast::FunctionArg],
        distinct: bool,
        clauses: &[ast::FunctionArgumentClause],
        x: &mut ExprCx<'_, '_>,
    ) -> Result<Expr> {
        let invalid = || SqlError::new(1111, "HY000", "Invalid use of group function");
        if x.in_agg || x.aggs.is_none() {
            return Err(invalid());
        }
        let mut separator = None;
        let mut order = Vec::new();
        let mut limit = None;
        for c in clauses {
            match c {
                ast::FunctionArgumentClause::Separator(v) if kind == AggKind::GroupConcat => {
                    match &v.value {
                        SqlValue::SingleQuotedString(s) | SqlValue::DoubleQuotedString(s) => {
                            separator = Some(s.as_bytes().to_vec());
                        }
                        _ => return Err(unsupported("this SEPARATOR")),
                    }
                }
                ast::FunctionArgumentClause::OrderBy(keys) if kind == AggKind::GroupConcat => {
                    x.in_agg = true;
                    let r = keys
                        .iter()
                        .map(|k| {
                            let desc = k.options.sort == Some(ast::OrderBySort::Desc);
                            self.expr_in(&k.expr, x, false).map(|e| (e, desc))
                        })
                        .collect::<Result<Vec<_>>>();
                    x.in_agg = false;
                    order = r?;
                }
                // MariaDB's `LIMIT [offset,] count`; MySQL has none.
                ast::FunctionArgumentClause::Limit(e)
                    if kind == AggKind::GroupConcat && self.maria() =>
                {
                    let n = |e: &ast::Expr| match e {
                        ast::Expr::Value(v) => match &v.value {
                            SqlValue::Number(n, _) => n.parse::<u64>().ok(),
                            _ => None,
                        },
                        _ => None,
                    };
                    limit = Some(
                        n(e).map(|c| (0, c))
                            .ok_or_else(|| unsupported("this GROUP_CONCAT LIMIT"))?,
                    );
                }
                ast::FunctionArgumentClause::Limit(_) if kind == AggKind::GroupConcat => {
                    return Err(syntax_error());
                }
                _ => return Err(unsupported(&format!("{name} with this clause"))),
            }
        }
        let (kind, arg) = match args {
            // `GROUP_CONCAT(a, b, ...)` concatenates its arguments.
            [_, _, ..] if kind == AggKind::GroupConcat => {
                let mut parts = Vec::with_capacity(args.len());
                x.in_agg = true;
                for a in args {
                    let r = match a {
                        ast::FunctionArg::Unnamed(ast::FunctionArgExpr::Expr(e)) => {
                            self.expr_in(e, x, false)
                        }
                        _ => Err(unsupported(&format!("{name} with these arguments"))),
                    };
                    match r {
                        Ok(e) => parts.push(e),
                        Err(e) => {
                            x.in_agg = false;
                            return Err(e);
                        }
                    }
                }
                x.in_agg = false;
                (kind, Some(Expr::Func("CONCAT".into(), parts)))
            }
            [ast::FunctionArg::Unnamed(ast::FunctionArgExpr::Wildcard)]
                if kind == AggKind::Count =>
            {
                (AggKind::CountStar, None)
            }
            [ast::FunctionArg::Unnamed(ast::FunctionArgExpr::Expr(e))] => {
                x.in_agg = true;
                let r = self.expr_in(e, x, false);
                x.in_agg = false;
                (kind, Some(r?))
            }
            // `COUNT(DISTINCT a, b, ...)` (SE1361): the first argument, the
            // others below.
            [ast::FunctionArg::Unnamed(ast::FunctionArgExpr::Expr(e)), ..]
                if kind == AggKind::Count && distinct =>
            {
                x.in_agg = true;
                let r = self.expr_in(e, x, false);
                x.in_agg = false;
                (kind, Some(r?))
            }
            _ => return Err(unsupported(&format!("{name} with these arguments"))),
        };
        let mut more = Vec::new();
        if kind == AggKind::Count && distinct {
            for a in args.iter().skip(1) {
                let ast::FunctionArg::Unnamed(ast::FunctionArgExpr::Expr(e)) = a else {
                    return Err(unsupported(&format!("{name} with these arguments")));
                };
                x.in_agg = true;
                let r = self.expr_in(e, x, false);
                x.in_agg = false;
                let e = r?;
                compile(&e, &self.session)?;
                more.push(e);
            }
        }
        let compiled = match &arg {
            Some(a) => Some(compile(a, &self.session)?),
            None => None,
        };
        // MySQL takes no geometry in MIN or MAX (1210, SE1853); a column
        // read as any value of its group (an aggregate of the same kind
        // inside) still may be one.
        if matches!(kind, AggKind::Min | AggKind::Max)
            && !self.session.persona.is_maria()
            && compiled.as_ref().is_some_and(|c| c.ty().geom.is_some())
        {
            let which = if kind == AggKind::Min { "min" } else { "max" };
            return Err(sprig_exec::SqlError::new(
                1210,
                "HY000",
                format!("Incorrect arguments to {which}"),
            ));
        }
        let ty = *Aggregate::new(kind, compiled, distinct, &self.session)?.ty();
        let spec = AggSpec {
            kind,
            arg,
            more,
            distinct,
            separator,
            order,
            limit,
            ty,
        };
        let Some(aggs) = x.aggs.as_deref_mut() else {
            return Err(invalid());
        };
        let at = aggs
            .iter()
            .position(|a| {
                a.kind == spec.kind
                    && a.arg == spec.arg
                    && a.more == spec.more
                    && a.distinct == spec.distinct
                    && a.separator == spec.separator
                    && a.order == spec.order
                    && a.limit == spec.limit
            })
            .unwrap_or_else(|| {
                aggs.push(spec);
                aggs.len() - 1
            });
        let ty = aggs[at].ty;
        Ok(slot_ref(AGG_BASE + at, name, &ty))
    }

    /// Runs a subquery that doesn't read its outer block. Gives its rows
    /// (at most `limit`, when given) and column types.
    fn run_subquery(
        &mut self,
        q: &ast::Query,
        x: &ExprCx<'_, '_>,
        limit: Option<usize>,
    ) -> Result<(Vec<Row>, Vec<ExprType>)> {
        let planned = self.query(q, Some(x.scope), "SUBQUERY");
        let mut planned = planned?;
        let types = planned.source.types();
        let mut ctx = sprig_exec::Ctx::new(&self.session);
        let mut rows = Vec::new();
        while let Some(row) = planned.source.next(&mut ctx)? {
            rows.push(row);
            if limit.is_some_and(|n| rows.len() >= n) {
                break;
            }
        }
        Ok((rows, types))
    }

    /// `[NOT] EXISTS` where it can't be a semi-join (under `OR`, in the
    /// select list): one truth value when the subquery doesn't read the
    /// outer block, else a count of the matching rows per outer row.
    fn exists(&mut self, q: &ast::Query, negated: bool, x: &mut ExprCx<'_, '_>) -> Result<Expr> {
        let refs = self.outer_refs;
        match self.exists_shapes(q, negated, x) {
            Err(e) if e.code == 1235 && x.applies.is_some() => {
                self.outer_refs = refs;
                self.dependent(q, DepKind::Exists { negated }, None, x)
            }
            r => r,
        }
    }

    fn exists_shapes(
        &mut self,
        q: &ast::Query,
        negated: bool,
        x: &mut ExprCx<'_, '_>,
    ) -> Result<Expr> {
        if let ast::SetExpr::Select(select) = &*q.body {
            if q.with.is_none() && q.fetch.is_none() && x.applies.is_some() {
                let id = self.next_id();
                let mut block = self.select_block(
                    select,
                    None,
                    q.limit_clause.as_ref(),
                    Some(x.scope),
                    true,
                    id,
                )?;
                if block.correlated.is_empty() {
                    block.items.clear();
                    block.order_by.clear();
                    let mut planned = self.plan_block(block, "SUBQUERY")?;
                    let mut ctx = sprig_exec::Ctx::new(&self.session);
                    let any = planned.source.next(&mut ctx)?.is_some();
                    return Ok(Expr::Bool(any != negated));
                }
                let simple = block.rels.len() == 1
                    && matches!(block.rels[0].kind, RelKind::Table(_))
                    && block.rels[0].outer_on.is_none()
                    && block.semis.is_empty()
                    && block.applies.is_empty()
                    && !block.grouped
                    && block.limit.is_none_or(|l| l > 0)
                    && block.offset == 0;
                let guard = x.guard();
                let Some(applies) = x.applies.as_deref_mut().filter(|_| simple) else {
                    return Err(unsupported(
                        "EXISTS of this form that reads its outer query here",
                    ));
                };
                let count = ExprType::bigint(false);
                applies.push(Apply {
                    guard,
                    rel: Some(block.rels.remove(0)),
                    keys: block.correlated,
                    filters: block.filters,
                    aggs: vec![AggSpec {
                        kind: AggKind::CountStar,
                        arg: None,
                        more: Vec::new(),
                        distinct: false,
                        separator: None,
                        order: Vec::new(),
                        limit: None,
                        ty: count,
                    }],
                    grouped: true,
                    item: Expr::binary(
                        if negated { BinOp::Eq } else { BinOp::Gt },
                        slot_ref(AGG_BASE, "count", &count),
                        Expr::int(0),
                    ),
                    first_by: Vec::new(),
                    ty: ExprType::boolean(),
                    id,
                    dep: None,
                });
                return Ok(slot_ref(
                    SUBQ_BASE + applies.len() - 1,
                    "exists",
                    &ExprType::boolean(),
                ));
            }
        }
        let rows = self.run_subquery(q, x, Some(1))?;
        Ok(Expr::Bool(rows.0.is_empty() == negated))
    }

    fn scalar_subquery(&mut self, q: &ast::Query, x: &mut ExprCx<'_, '_>) -> Result<Expr> {
        let refs = self.outer_refs;
        match self.scalar_shapes(q, x) {
            Err(e) if e.code == 1235 && x.applies.is_some() => {
                self.outer_refs = refs;
                self.dependent(q, DepKind::Scalar, None, x)
            }
            r => r,
        }
    }

    fn scalar_shapes(&mut self, q: &ast::Query, x: &mut ExprCx<'_, '_>) -> Result<Expr> {
        let one_column = || SqlError::new(1241, "21000", "Operand should contain 1 column(s)");
        let (rows, types) = match &*q.body {
            // One SELECT may be tied to this block by equalities: it is
            // then computed per row of the block.
            ast::SetExpr::Select(select)
                if q.with.is_none() && q.fetch.is_none() && x.applies.is_some() =>
            {
                let id = self.next_id();
                let mut block = self.select_block(
                    select,
                    q.order_by.as_ref(),
                    q.limit_clause.as_ref(),
                    Some(x.scope),
                    true,
                    id,
                )?;
                if !block.correlated.is_empty() {
                    let simple = block.rels.len() == 1
                        && matches!(block.rels[0].kind, RelKind::Table(_))
                        && block.rels[0].outer_on.is_none()
                        && block.semis.is_empty()
                        && block.applies.is_empty()
                        && block.group_by.is_empty()
                        && block.having.is_none()
                        && !block.distinct
                        && (block.limit.is_none() || (block.limit == Some(1) && !block.grouped))
                        && block.offset == 0;
                    if !simple {
                        return Err(unsupported(
                            "a scalar subquery of this form that reads its outer query",
                        ));
                    }
                    let first_by = if block.limit == Some(1) {
                        std::mem::take(&mut block.order_by)
                    } else {
                        Vec::new()
                    };
                    let first = block.limit == Some(1);
                    if block.items.len() != 1 {
                        return Err(one_column());
                    }
                    let item = block.items.remove(0).expr;
                    let ty = self.type_of(&item)?.nullable();
                    let guard = x.guard();
                    let Some(applies) = x.applies.as_deref_mut() else {
                        return Err(unsupported("a subquery that reads its outer query here"));
                    };
                    applies.push(Apply {
                        guard,
                        rel: Some(block.rels.remove(0)),
                        keys: block.correlated,
                        filters: block.filters,
                        aggs: block.aggs,
                        grouped: block.grouped,
                        item,
                        first_by: if first && first_by.is_empty() {
                            // LIMIT 1 without an order: any one row; a
                            // constant key keeps the first one read.
                            vec![(Expr::int(0), false)]
                        } else {
                            first_by
                        },
                        ty,
                        id,
                        dep: None,
                    });
                    return Ok(slot_ref(SUBQ_BASE + applies.len() - 1, "subquery", &ty));
                }
                let mut planned = self.plan_block(block, "SUBQUERY")?;
                let types = planned.source.types();
                let mut ctx = sprig_exec::Ctx::new(&self.session);
                let mut rows = Vec::new();
                while let Some(row) = planned.source.next(&mut ctx)? {
                    rows.push(row);
                    if rows.len() >= 2 {
                        break;
                    }
                }
                (rows, types)
            }
            _ => self.run_subquery(q, x, Some(2))?,
        };
        if types.len() != 1 {
            return Err(one_column());
        }
        match rows.as_slice() {
            [] => Ok(Expr::Null),
            // A hexadecimal literal's value stays one: `(SELECT 0x31) + 0`
            // is 49 on both servers, and a number column stores 49. On
            // MySQL a function's result is a binary string here
            // (`(SELECT COALESCE(0x31))` stores 1); on MariaDB it keeps
            // its type (SE1312).
            [row] => Ok(match &row[0] {
                Value::Bytes(b) if types[0].hex && (self.maria() || hex_item(q)) => {
                    Expr::Hex(b.to_vec())
                }
                v => literal(v, &types[0]),
            }),
            _ => Err(SqlError::new(
                1242,
                "21000",
                "Subquery returns more than 1 row",
            )),
        }
    }

    fn in_subquery(
        &mut self,
        a: Box<Expr>,
        q: &ast::Query,
        negated: bool,
        x: &mut ExprCx<'_, '_>,
    ) -> Result<Expr> {
        if q.limit_clause.is_some() || q.fetch.is_some() {
            let server = if self.maria() { "MariaDB" } else { "MySQL" };
            return Err(SqlError::new(
                1235,
                "42000",
                format!(
                    "This version of {server} doesn't yet support 'LIMIT & IN/ALL/ANY/SOME subquery'"
                ),
            ));
        }
        let refs = self.outer_refs;
        let (rows, types) = match self.run_subquery(q, x, None) {
            Ok(r) => r,
            Err(e) if e.code == 1235 && x.applies.is_some() => {
                self.outer_refs = refs;
                return self.dependent(q, DepKind::In { negated }, Some(*a), x);
            }
            Err(e) => return Err(e),
        };
        // `(a, b) IN (SELECT x, y ...)` where it isn't a semi-join (the
        // select list, under `OR`, `NOT IN`): the rows as row values, which
        // the expression engine compares as `(a, b) IN ((1, 2), ...)`
        // (SE1357).
        let width = match &*a {
            Expr::Func(n, items) if n == "ROW" => items.len(),
            _ => 1,
        };
        if types.len() != width {
            return Err(SqlError::new(
                1241,
                "21000",
                format!("Operand should contain {width} column(s)"),
            ));
        }
        if rows.is_empty() {
            return Ok(Expr::Bool(negated));
        }
        let list = if width == 1 {
            rows.iter().map(|r| literal(&r[0], &types[0])).collect()
        } else {
            rows.iter()
                .map(|r| {
                    Expr::Func(
                        "ROW".into(),
                        r.iter().zip(&types).map(|(v, t)| literal(v, t)).collect(),
                    )
                })
                .collect()
        };
        Ok(Expr::In(a, list, negated))
    }

    /// `a op ANY (subquery)` (or `SOME`) and `a op ALL (subquery)`. `= ANY`
    /// is `IN` and `<> ALL` is `NOT IN`; otherwise the subquery's values
    /// `v1 .. vn` make `a op v1 OR .. OR a op vn` (`ANY`) or the same with
    /// `AND` (`ALL`), whose three-valued logic is the quantifier's as both
    /// servers answer it (no rows: `ANY` false and `ALL` true, whatever
    /// `a`). A subquery that reads its outer query goes the dependent path.
    fn quantified(
        &mut self,
        left: &ast::Expr,
        op: &BinaryOperator,
        right: &ast::Expr,
        all: bool,
        x: &mut ExprCx<'_, '_>,
    ) -> Result<Expr> {
        let ast::Expr::Subquery(q) = right else {
            let word = if all { "ALL" } else { "ANY" };
            return Err(unsupported(&format!(
                "{word} of a value that isn't a subquery"
            )));
        };
        let op = match op {
            BinaryOperator::Eq => BinOp::Eq,
            BinaryOperator::NotEq => BinOp::Ne,
            BinaryOperator::Gt => BinOp::Gt,
            BinaryOperator::Lt => BinOp::Lt,
            BinaryOperator::GtEq => BinOp::Ge,
            BinaryOperator::LtEq => BinOp::Le,
            other => {
                return Err(unsupported(&format!(
                    "the operator {other} with ANY or ALL"
                )));
            }
        };
        let a = self.boxed(left, x)?;
        if (op == BinOp::Eq && !all) || (op == BinOp::Ne && all) {
            return self.in_subquery(a, q, all, x);
        }
        if q.limit_clause.is_some() || q.fetch.is_some() {
            let server = if self.maria() { "MariaDB" } else { "MySQL" };
            return Err(SqlError::new(
                1235,
                "42000",
                format!(
                    "This version of {server} doesn't yet support 'LIMIT & IN/ALL/ANY/SOME subquery'"
                ),
            ));
        }
        let refs = self.outer_refs;
        let (rows, types) = match self.run_subquery(q, x, None) {
            Ok(r) => r,
            Err(e) if e.code == 1235 && x.applies.is_some() => {
                self.outer_refs = refs;
                return self.dependent(q, DepKind::Quantified { op, all }, Some(*a), x);
            }
            Err(e) => return Err(e),
        };
        if types.len() != 1 {
            return Err(SqlError::new(
                1241,
                "21000",
                "Operand should contain 1 column(s)",
            ));
        }
        let each = rows
            .iter()
            .map(|r| Expr::Binary(op, a.clone(), Box::new(literal(&r[0], &types[0]))))
            .collect();
        Ok(quantifier_fold(each, all))
    }
}

/// The comparisons of `a op ANY | ALL (subquery)` joined by `OR` (`ANY`) or
/// `AND` (`ALL`) as a balanced tree (a long subquery stays shallow); no
/// comparisons: `ANY` false, `ALL` true.
pub(crate) fn quantifier_fold(mut each: Vec<Expr>, all: bool) -> Expr {
    match each.len() {
        0 => Expr::Bool(all),
        1 => each.swap_remove(0),
        n => {
            let right = each.split_off(n / 2);
            Expr::Binary(
                if all { BinOp::And } else { BinOp::Or },
                Box::new(quantifier_fold(each, all)),
                Box::new(quantifier_fold(right, all)),
            )
        }
    }
}

/// A reference to column `i` of a relation whose row starts at `base`.
/// MySQL's syntax error, for an interval or a unit where the grammar has
/// none.
fn syntax_error() -> SqlError {
    SqlError::new(
        1064,
        "42000",
        "You have an error in your SQL syntax; check the manual that corresponds to your server version for the right syntax to use",
    )
}

/// The units `TIMESTAMPADD` and `TIMESTAMPDIFF` take.
const TIMESTAMP_UNITS: &[&str] = &[
    "MICROSECOND",
    "SECOND",
    "MINUTE",
    "HOUR",
    "DAY",
    "WEEK",
    "MONTH",
    "QUARTER",
    "YEAR",
];

/// The interval unit `f` names, as the keyword argument the date and time
/// functions take; 1064 for a field neither server has.
fn unit_keyword(f: &ast::DateTimeField) -> Result<Expr> {
    use ast::DateTimeField as F;
    let name = match f {
        F::Year => "YEAR",
        F::Month => "MONTH",
        F::Week(None) => "WEEK",
        F::Day => "DAY",
        F::Hour => "HOUR",
        F::Minute => "MINUTE",
        F::Second => "SECOND",
        F::Microsecond => "MICROSECOND",
        F::Quarter => "QUARTER",
        F::Custom(i) if i.quote_style.is_none() && crate::dialect::compound_unit(&i.value) => {
            return Ok(Expr::Keyword(i.value.to_ascii_uppercase()));
        }
        _ => return Err(syntax_error()),
    };
    Ok(Expr::Keyword(name.into()))
}

pub(crate) fn table_col(base: usize, i: usize, c: &crate::catalog::ColumnDef) -> Expr {
    Expr::Column(ColumnRef {
        slot: base + i,
        ty: c.ty,
        nullable: c.nullable,
        name: c.name.clone(),
        mb3: c.mb3,
        zerofill: c.zerofill,
    })
}

/// The named columns of a derived table's rows.
/// The name of user variable `@v` (lower case, unquoted) when `e` is one.
fn user_var(e: &ast::Expr) -> Option<String> {
    let ast::Expr::Identifier(i) = e else {
        return None;
    };
    let n = i.value.strip_prefix('@')?;
    if n.starts_with('@') || n.is_empty() {
        return None;
    }
    let n = match n.as_bytes()[0] {
        q @ (b'`' | b'\'' | b'"') if n.len() >= 2 && n.as_bytes()[n.len() - 1] == q => {
            &n[1..n.len() - 1]
        }
        _ => n,
    };
    Some(n.to_ascii_lowercase())
}

pub(crate) fn derived_cols(base: usize, names: &[String], types: &[ExprType]) -> Vec<RelCol> {
    names
        .iter()
        .zip(types)
        .enumerate()
        .map(|(i, (name, ty))| RelCol {
            name: name.clone(),
            expr: Expr::Column(ColumnRef {
                slot: base + i,
                ty: slot_type(ty),
                nullable: ty.nullable,
                name: name.clone(),
                mb3: ty.mb3,
                zerofill: 0,
            }),
        })
        .collect()
}

#[cfg(test)]
mod literal_fsp_tests {
    use super::literal_fsp;

    /// `TIME '12:13:14'` has no fraction; `.5` one digit (SE1359).
    #[test]
    fn a_temporal_literals_precision_is_its_fraction() {
        assert_eq!(literal_fsp("12:13:14"), 0);
        assert_eq!(literal_fsp("12:13:14.5"), 1);
        assert_eq!(literal_fsp("2000-01-01 10:00:00.123456789"), 6);
        assert_eq!(literal_fsp("2000-01-01"), 0);
    }
}

#[cfg(test)]
mod cast_target_tests {
    use super::{CastTarget, cast_target};
    use sqlparser::ast::{Expr, SelectItem, SetExpr, Statement};
    use sqlparser::parser::Parser;

    /// The cast of `SELECT CAST(...)`'s first item: its type and operand.
    fn cast(sql: &str, maria: bool) -> Result<CastTarget, (u16, String)> {
        let stmt = Parser::parse_sql(&crate::dialect::SprigMySql, sql)
            .unwrap()
            .pop()
            .unwrap();
        let Statement::Query(q) = stmt else {
            panic!("{sql}")
        };
        let SetExpr::Select(s) = *q.body else {
            panic!("{sql}")
        };
        let SelectItem::UnnamedExpr(e) = &s.projection[0] else {
            panic!("{sql}")
        };
        let (Expr::Cast {
            expr, data_type, ..
        }
        | Expr::Convert {
            expr,
            data_type: Some(data_type),
            ..
        }) = e
        else {
            panic!("{sql}")
        };
        cast_target(data_type, expr, maria).map_err(|e| (e.code, e.message))
    }

    /// Each server's refusal of a precision or scale (black-box, 18 Dec
    /// 2026; SE2527), and `DOUBLE PRECISION` (MySQL's).
    #[test]
    fn a_cast_types_bounds_are_the_servers() {
        for (sql, my, ma) in [
            (
                "SELECT CAST(a AS DATETIME(7)) FROM t",
                "Too-big precision 7 specified for 'CAST'. Maximum is 6.",
                "Too big precision specified for 'a'. Maximum is 6",
            ),
            (
                "SELECT CAST(1+1 AS TIME(9))",
                "Too-big precision 9 specified for 'CAST'. Maximum is 6.",
                "Too big precision specified for '1 + 1'. Maximum is 6",
            ),
            (
                "SELECT CAST('x' AS DATETIME(7))",
                "Too-big precision 7 specified for 'CAST'. Maximum is 6.",
                "Too big precision specified for 'x'. Maximum is 6",
            ),
            (
                "SELECT CONVERT(a, DATETIME(7)) FROM t",
                "Too-big precision 7 specified for 'CAST'. Maximum is 6.",
                "Too big precision specified for 'a'. Maximum is 6",
            ),
            (
                "SELECT CAST(1 AS DECIMAL(66,2))",
                "Too-big precision 66 specified for '1'. Maximum is 65.",
                "Too big precision specified for '1'. Maximum is 65",
            ),
            (
                "SELECT CAST(1 AS DECIMAL(10,11))",
                "For float(M,D), double(M,D) or decimal(M,D), M must be >= D (column '').",
                "For float(M,D), double(M,D) or decimal(M,D), M must be >= D (column '')",
            ),
        ] {
            let code = |m: &str| match m.as_bytes()[0] {
                b'F' => 1427,
                _ => 1426,
            };
            assert_eq!(
                cast(sql, false).unwrap_err(),
                (code(my), my.into()),
                "{sql}"
            );
            assert_eq!(cast(sql, true).unwrap_err(), (code(ma), ma.into()), "{sql}");
        }
        assert_eq!(
            cast("SELECT CAST(1 AS DECIMAL(65,31))", false).unwrap_err(),
            (
                1425,
                "Too big scale 31 specified for column '1'. Maximum is 30.".into()
            )
        );
        assert_eq!(
            cast("SELECT CAST(1 AS DECIMAL(65,31))", true).unwrap(),
            CastTarget::Decimal(65, 31)
        );
        // SE2627: MariaDB refuses a scale over 38 (it ran as 38), before a
        // scale over the precision; MySQL checks the precision first.
        for (sql, operand) in [
            ("SELECT CAST(1 AS DECIMAL(65,39))", "1"),
            ("SELECT CAST(1 AS DECIMAL(40,39))", "1"),
            ("SELECT CAST(1 AS DECIMAL(65,65))", "1"),
            ("SELECT CAST(1 AS DECIMAL(65,66))", "1"),
            ("SELECT CAST(1 AS DEC(65,39))", "1"),
            ("SELECT CONVERT(1.5, DECIMAL(65,39))", "1.5"),
            ("SELECT CAST('2.5' AS DECIMAL(40,39))", "2.5"),
        ] {
            assert_eq!(
                cast(sql, true).unwrap_err(),
                (
                    1425,
                    format!("Too big scale specified for '{operand}'. Maximum is 38")
                ),
                "{sql}"
            );
        }
        assert_eq!(
            cast("SELECT CAST('2.5' AS DECIMAL(40,39))", false).unwrap_err(),
            (
                1425,
                "Too big scale 39 specified for column ''2.5''. Maximum is 30.".into()
            )
        );
        assert_eq!(
            cast("SELECT CAST(1 AS DECIMAL(65,66))", false).unwrap_err(),
            (
                1427,
                "For float(M,D), double(M,D) or decimal(M,D), M must be >= D (column '').".into()
            )
        );
        assert_eq!(
            cast("SELECT CAST(1 AS DECIMAL(65,40))", false).unwrap_err(),
            (
                1425,
                "Too big scale 40 specified for column '1'. Maximum is 30.".into()
            )
        );
        assert_eq!(
            cast("SELECT CAST(1 AS DECIMAL(66,39))", true)
                .unwrap_err()
                .0,
            1426
        );
        for (sql, p, s) in [
            ("SELECT CAST(1 AS DECIMAL(65,38))", 65, 38),
            ("SELECT CAST(1 AS DECIMAL(38,38))", 38, 38),
            ("SELECT CAST(1 AS DECIMAL(39,38))", 39, 38),
        ] {
            assert_eq!(cast(sql, true).unwrap(), CastTarget::Decimal(p, s), "{sql}");
        }
        assert_eq!(
            cast("SELECT CAST(a AS DATETIME(6))", false).unwrap(),
            CastTarget::DateTime(6)
        );
        assert_eq!(
            cast("SELECT CAST(1.5 AS DOUBLE PRECISION)", false).unwrap(),
            CastTarget::Double
        );
    }
}
