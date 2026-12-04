//! From a parsed `SELECT` to a resolved query block: the `FROM` items with
//! their joins, and every clause's expressions bound to the block's slots.

use sprig_engine::row::Value;
use sprig_exec::ops::Aggregate;
use sprig_exec::{BinOp, ColumnRef, Expr, Result, SqlError, compile};
use sqlparser::ast::{self, Value as SqlValue};

use crate::exprs;
use crate::plan::Cx;
use crate::resolve::{
    AGG_BASE, AggSpec, Apply, Block, Clause, Deferred, Derived, ExprCx, Item, OUTER_BASE, Rel,
    RelCol, RelKind, Scope, SemiJoin, SimpleInner, StarCol, SubRel, WinSpec, derived_cols,
    object_name, table_col, unknown_column, unsupported,
};

/// The `FROM` clause as it is built up.
#[derive(Default)]
struct From {
    rels: Vec<Rel>,
    star: Vec<StarCol>,
    filters: Vec<Expr>,
    next_slot: usize,
    /// Inner joins' `ON` conditions that hold a subquery: resolved with
    /// the block's `WHERE` (an inner join's `ON` filters the same rows),
    /// where a scalar subquery may read the row it is computed for.
    deferred_on: Vec<ast::Expr>,
    /// The positions in `filters` of inner joins' `ON` conditions.
    on_conds: Vec<usize>,
}

/// Whether a column of type `col` holds every value of an expression of
/// type `e` unchanged (see `Cx::read_generated`).
fn holds_unchanged(e: &sprig_exec::ExprType, col: &sprig_exec::ExprType) -> bool {
    use sprig_exec::types::Kind;
    if e.kind != col.kind {
        return false;
    }
    match e.kind {
        // A longer string can't be in a row a strict write made (MariaDB's
        // `LOWER` reports twice the length and still uses the key).
        Kind::Str => e.coll == col.coll,
        Kind::Int => (e.unsigned || !col.unsigned) && e.prec <= col.prec,
        Kind::Decimal => e.dec == col.dec && e.prec <= col.prec,
        Kind::Time | Kind::DateTime | Kind::Timestamp => e.dec == col.dec,
        _ => true,
    }
}

/// `e` with each function under one name of its synonyms: MariaDB stores
/// `LOWER(x)` as `lcase(x)`, `SUBSTRING` as `substr`.
fn canon(e: &Expr) -> Expr {
    exprs::rewrite(e, &mut |x| match x {
        Expr::Func(name, args) => {
            let same = match name.as_str() {
                "LCASE" => "LOWER",
                "UCASE" => "UPPER",
                "SUBSTR" | "MID" => "SUBSTRING",
                "CHARACTER_LENGTH" => "CHAR_LENGTH",
                "OCTET_LENGTH" => "LENGTH",
                "POW" => "POWER",
                "CEIL" => "CEILING",
                _ => return None,
            };
            Some(Expr::Func(
                same.to_owned(),
                args.iter().map(canon).collect(),
            ))
        }
        _ => None,
    })
}

/// Whether `e` holds a subquery.
fn has_subquery(e: &ast::Expr) -> bool {
    let mut found = false;
    let _ = ast::visit_expressions(e, |x: &ast::Expr| {
        if matches!(
            x,
            ast::Expr::Subquery(_) | ast::Expr::Exists { .. } | ast::Expr::InSubquery { .. }
        ) {
            found = true;
        }
        std::ops::ControlFlow::<()>::Continue(())
    });
    found
}

fn nullable_cols(rel: &mut Rel) {
    for c in &mut rel.cols {
        c.expr = exprs::rewrite(&c.expr, &mut |e| match e {
            Expr::Column(r) => Some(Expr::Column(ColumnRef {
                nullable: true,
                ..r.clone()
            })),
            _ => None,
        });
    }
}

fn split_and<'e>(e: &'e ast::Expr, out: &mut Vec<&'e ast::Expr>) {
    match e {
        ast::Expr::BinaryOp {
            left,
            op: ast::BinaryOperator::And,
            right,
        } => {
            split_and(left, out);
            split_and(right, out);
        }
        ast::Expr::Nested(inner) => split_and(inner, out),
        other => out.push(other),
    }
}

/// How many column names (and `*`s) a block is written with, those of its
/// subqueries included.
fn names_in(select: &ast::Select, order_by: Option<&ast::OrderBy>) -> usize {
    let mut n = 0usize;
    let mut count = |e: &ast::Expr| {
        n += usize::from(matches!(
            e,
            ast::Expr::Identifier(_) | ast::Expr::CompoundIdentifier(_)
        ));
        std::ops::ControlFlow::<()>::Continue(())
    };
    let _ = ast::visit_expressions(select, &mut count);
    if let Some(o) = order_by {
        let _ = ast::visit_expressions(o, &mut count);
    }
    n + select
        .projection
        .iter()
        .filter(|i| {
            matches!(
                i,
                ast::SelectItem::Wildcard(_) | ast::SelectItem::QualifiedWildcard(..)
            )
        })
        .count()
}

impl Cx<'_> {
    fn add_rel(&mut self, from: &mut From, mut rel: Rel) -> Result<usize> {
        for name in rel.names() {
            if from
                .rels
                .iter()
                .any(|r| !r.hidden && r.names().iter().any(|n| n.eq_ignore_ascii_case(name)))
            {
                return Err(SqlError::new(
                    1066,
                    "42000",
                    format!("Not unique table/alias: '{name}'"),
                ));
            }
        }
        rel.base = from.next_slot;
        let base = rel.base;
        for c in &mut rel.cols {
            c.expr = exprs::remap(&c.expr, &|s| s + base);
        }
        for p in &mut rel.pending {
            *p = exprs::remap(p, &|s| s + base);
        }
        from.next_slot += rel.width;
        from.rels.push(rel);
        Ok(from.rels.len() - 1)
    }

    /// A relation from a table factor, with slots counted from zero (the
    /// caller places it). `merge` allows a derived table to become its
    /// underlying table; `inner` says the relation is the inner side of a
    /// left join. `outer`: the enclosing query's names, which a derived
    /// table or a common table expression reads on the MySQL port (SE1362).
    fn relation(
        &mut self,
        tf: &ast::TableFactor,
        merge: bool,
        inner: bool,
        outer: Option<&Scope<'_>>,
    ) -> Result<Rel> {
        // MySQL 8.4's derived tables read the enclosing query's columns;
        // MariaDB's don't (1054).
        let outer = outer.filter(|_| !self.session.persona.is_maria());
        match tf {
            ast::TableFactor::Table {
                name, alias, args, ..
            } => {
                if args.is_some() {
                    return Err(unsupported("a table function"));
                }
                let parts = object_name(name)?;
                let alias_name = alias.as_ref().map(|a| a.name.value.clone());
                if let [single] = parts.as_slice() {
                    let shown = alias_name.clone().unwrap_or_else(|| single.clone());
                    if let Some(rel) = self.working_rel(single, shown.clone()) {
                        return Ok(rel);
                    }
                    if let Some(def) = self.find_cte(single) {
                        if def.recursive {
                            return self.recursive_rel(&def, shown);
                        }
                        let columns: Vec<String> = def
                            .cte
                            .alias
                            .columns
                            .iter()
                            .map(|c| c.name.value.clone())
                            .collect();
                        // A later reference to an expression whose first
                        // reference was planned on its own: resolved only
                        // if it isn't read from another reference's rows.
                        let shape = def.shape.borrow().clone();
                        if let Some(shape) = shape
                            && self.working.is_empty()
                        {
                            def.refs.set(def.refs.get() + 1);
                            let sees = def.sees.min(self.ctes.len());
                            let derived = Derived::deferred(
                                Deferred {
                                    def: def.clone(),
                                    ctes: self.ctes[..sees].to_vec(),
                                    columns,
                                    alias: shown.clone(),
                                    inner,
                                },
                                shape.types.clone(),
                            );
                            derived.set_cte(def.clone());
                            let cols = derived_cols(0, &shape.names, &derived.types);
                            return Ok(Rel {
                                alias: shown.clone(),
                                shown,
                                qualified: None,
                                width: cols.len(),
                                kind: RelKind::Derived(derived),
                                cols,
                                base: 0,
                                outer_on: None,
                                outer_dep: None,
                                pending: Vec::new(),
                                hidden: false,
                                subs: Vec::new(),
                                derived_id: shape.id,
                            });
                        }
                        // Its query sees only the expressions defined
                        // before it.
                        let later = self.ctes.split_off(def.sees.min(self.ctes.len()));
                        let maria = self.session.persona.is_maria();
                        let rel = self
                            .derived_rel(&def.cte.query, &columns, shown, merge, inner, outer)
                            .and_then(|rel| {
                                let width = rel.cols.len();
                                crate::recursive::check_column_list(maria, columns.len(), width)
                                    .map(|()| rel)
                            });
                        self.ctes.extend(later);
                        // Counted, so that an expression named more than
                        // once can be computed once (not while a recursive
                        // expression's passes are made: each pass is
                        // planned on its own).
                        def.refs.set(def.refs.get() + 1);
                        if let Ok(Rel {
                            kind: RelKind::Derived(d),
                            cols,
                            derived_id,
                            ..
                        }) = &rel
                            && self.working.is_empty()
                        {
                            d.set_cte(def.clone());
                            if def.pure() {
                                *def.shape.borrow_mut() = Some(crate::recursive::CteShape {
                                    names: cols.iter().map(|c| c.name.clone()).collect(),
                                    types: d.types.clone(),
                                    id: *derived_id,
                                });
                            }
                        }
                        return rel;
                    }
                }
                let (schema, table) = match parts.as_slice() {
                    [t] => (
                        self.catalog
                            .default_schema()
                            .ok_or_else(|| SqlError::new(1046, "3D000", "No database selected"))?,
                        t.clone(),
                    ),
                    [s, t] => (s.clone(), t.clone()),
                    _ => return Err(unsupported("a table name of more than two parts")),
                };
                let def = self.catalog.table(&schema, &table).ok_or_else(|| {
                    SqlError::new(
                        1146,
                        "42S02",
                        format!("Table '{schema}.{table}' doesn't exist"),
                    )
                })?;
                let cols = def
                    .columns
                    .iter()
                    .enumerate()
                    .map(|(i, c)| RelCol {
                        name: c.name.clone(),
                        expr: table_col(0, i, c),
                    })
                    .collect();
                let alias = alias_name.unwrap_or_else(|| table.clone());
                Ok(Rel {
                    shown: alias.clone(),
                    alias,
                    qualified: Some((schema, table)),
                    width: def.columns.len(),
                    kind: RelKind::Table(def),
                    cols,
                    base: 0,
                    outer_on: None,
                    outer_dep: None,
                    pending: Vec::new(),
                    hidden: false,
                    subs: Vec::new(),
                    derived_id: None,
                })
            }
            ast::TableFactor::Derived {
                lateral: false,
                subquery,
                alias,
                ..
            } => {
                let Some(alias) = alias else {
                    return Err(SqlError::new(
                        1248,
                        "42000",
                        "Every derived table must have its own alias",
                    ));
                };
                let columns: Vec<String> =
                    alias.columns.iter().map(|c| c.name.value.clone()).collect();
                self.derived_rel(
                    subquery,
                    &columns,
                    alias.name.value.clone(),
                    merge,
                    inner,
                    outer,
                )
            }
            ast::TableFactor::NestedJoin {
                table_with_joins,
                alias,
            } if alias.as_ref().is_none_or(|a| a.name.value == RIGHT_MARK) => {
                self.nested_rel(table_with_joins)
            }
            other => Err(unsupported(&format!("{other} in FROM"))),
        }
    }

    /// A derived table (or a reference to a common table expression) as a
    /// relation. A query that only filters and projects one stored table
    /// is merged: the relation is that table, with the query's columns as
    /// names for expressions over it, so the table's keys stay usable.
    /// Anything else is planned on its own and its rows are held.
    pub(crate) fn derived_rel(
        &mut self,
        q: &ast::Query,
        columns: &[String],
        alias: String,
        merge: bool,
        inner: bool,
        outer: Option<&Scope<'_>>,
    ) -> Result<Rel> {
        let rename = |mut names: Vec<String>| -> Result<Vec<String>> {
            for (i, c) in columns.iter().enumerate() {
                if i < names.len() {
                    names[i] = c.clone();
                }
            }
            for (i, n) in names.iter().enumerate() {
                if names[..i].iter().any(|m| m.eq_ignore_ascii_case(n)) {
                    return Err(SqlError::new(
                        1060,
                        "42S21",
                        format!("Duplicate column name '{n}'"),
                    ));
                }
            }
            Ok(names)
        };
        let simple = match &*q.body {
            ast::SetExpr::Select(select)
                if q.fetch.is_none() && q.for_clause.is_none() && q.pipe_operators.is_empty() =>
            {
                Some(select)
            }
            _ => None,
        };
        let Some(select) = simple else {
            // A set operation (or one in parentheses with its own `ORDER
            // BY`/`LIMIT`) is resolved now and planned with its block, so
            // that the block's conditions can move into its parts.
            if let Some((query, names, types, id)) = self.lazy_derived(q)? {
                let names = rename(names)?;
                let derived = Derived::lazy_query(query, types);
                let cols = derived_cols(0, &names, &derived.types);
                return Ok(Rel {
                    shown: alias.clone(),
                    alias,
                    qualified: None,
                    width: cols.len(),
                    kind: RelKind::Derived(derived),
                    cols,
                    base: 0,
                    outer_on: None,
                    outer_dep: None,
                    pending: Vec::new(),
                    hidden: false,
                    subs: Vec::new(),
                    derived_id: Some(id),
                });
            }
            let planned = self.query(q, outer, "DERIVED")?;
            let names = rename(planned.names.clone())?;
            let id = planned.id;
            let derived = Derived::new(planned.source, planned.est_rows);
            let cols = derived_cols(0, &names, &derived.types);
            return Ok(Rel {
                shown: alias.clone(),
                alias,
                qualified: None,
                width: cols.len(),
                kind: RelKind::Derived(derived),
                cols,
                base: 0,
                outer_on: None,
                outer_dep: None,
                pending: Vec::new(),
                hidden: false,
                subs: Vec::new(),
                derived_id: Some(id),
            });
        };
        // A `WITH` before the `SELECT`: its expressions are in scope while
        // the `SELECT` is resolved (every reference is resolved now).
        let mark = self.open_with(q.with.as_ref())?;
        let id = self.next_id();
        let block = self.select_block(
            select,
            q.order_by.as_ref(),
            q.limit_clause.as_ref(),
            outer,
            false,
            id,
        );
        self.ctes.truncate(mark);
        let mut block = block?;
        let names = rename(block.items.iter().map(|i| i.name.clone()).collect())?;
        let plain = block.rels.len() == 1
            && matches!(block.rels[0].kind, RelKind::Table(_))
            && block.rels[0].outer_on.is_none()
            && block.semis.is_empty()
            && block.applies.is_empty()
            && block.windows.is_empty()
            && !block.grouped
            && !block.distinct
            && block.limit.is_none()
            && block.offset == 0
            && block.items.iter().all(|i| !exprs::is_volatile(&i.expr))
            // Under a left join a computed column would be computed on
            // the NULL row too: only plain columns pass through.
            && (!inner || block.items.iter().all(|i| matches!(i.expr, Expr::Column(_))));
        let copies = || {
            let size = block
                .items
                .iter()
                .map(|i| exprs::nodes(&i.expr, exprs::COPY_BUDGET + 1))
                .max()
                .unwrap_or(1);
            exprs::copies_too_much(self.refs, size)
        };
        if merge && plain && !copies() {
            let rel = block.rels.remove(0);
            let mut pending = rel.pending;
            pending.extend(block.filters);
            return Ok(Rel {
                shown: rel.shown,
                alias,
                qualified: None,
                kind: rel.kind,
                width: rel.width,
                cols: names
                    .into_iter()
                    .zip(block.items)
                    .map(|(name, item)| RelCol {
                        name,
                        expr: item.expr,
                    })
                    .collect(),
                base: 0,
                outer_on: None,
                outer_dep: None,
                pending,
                hidden: false,
                subs: Vec::new(),
                derived_id: None,
            });
        }
        let types = block
            .items
            .iter()
            .map(|i| self.type_of(&i.expr))
            .collect::<Result<Vec<_>>>()?;
        let cols = derived_cols(0, &names, &types);
        Ok(Rel {
            shown: alias.clone(),
            alias,
            qualified: None,
            width: cols.len(),
            kind: RelKind::Derived(Derived::lazy(block, types)),
            cols,
            base: 0,
            outer_on: None,
            outer_dep: None,
            pending: Vec::new(),
            hidden: false,
            subs: Vec::new(),
            derived_id: Some(id),
        })
    }

    fn from_clause(
        &mut self,
        tables: &[ast::TableWithJoins],
        outer: Option<&Scope<'_>>,
    ) -> Result<From> {
        // `FROM DUAL` reads no table.
        let dual = |t: &ast::TableWithJoins| {
            t.joins.is_empty()
                && matches!(&t.relation, ast::TableFactor::Table { name, alias: None, args: None, .. }
                    if matches!(name.0.as_slice(), [p] if p.as_ident().is_some_and(|i| i.quote_style.is_none() && i.value.eq_ignore_ascii_case("dual"))))
        };
        let tables = match tables {
            [t] if dual(t) => &[],
            _ => tables,
        };
        let flat;
        let tables = match flatten_nested(tables) {
            Some(f) => {
                flat = f;
                flat.as_slice()
            }
            None => tables,
        };
        let maria = self.session.persona.is_maria();
        let mut from = From::default();
        for twj in tables {
            let rewritten;
            let twj = match right_chain(twj) {
                Some(t) => {
                    rewritten = t;
                    &rewritten
                }
                None => twj,
            };
            // A RIGHT JOIN turns the first relation into an inner side
            // after the fact: it is then kept as written.
            let any_right = twj.joins.iter().any(|j| {
                matches!(
                    j.join_operator,
                    ast::JoinOperator::Right(_) | ast::JoinOperator::RightOuter(_)
                )
            });
            // A table function reads the items before it.
            let first = if matches!(twj.relation, ast::TableFactor::JsonTable { .. }) {
                let scope = Scope {
                    rels: &from.rels,
                    star: &from.star,
                    visible: 0..from.rels.len(),
                    outer,
                };
                self.json_table_rel(&twj.relation, &scope)?
            } else if crate::lateral::is_lateral(&twj.relation) {
                // `FROM a, LATERAL (...) d`: it reads the items before it.
                let scope = Scope {
                    rels: &from.rels,
                    star: &from.star,
                    visible: 0..from.rels.len(),
                    outer,
                };
                self.lateral_rel(&twj.relation, &scope, false)?
            } else {
                self.relation(&twj.relation, !any_right, false, outer)?
            };
            let first = self.add_rel(&mut from, first)?;
            let pending = std::mem::take(&mut from.rels[first].pending);
            from.filters.extend(pending);
            let chain_start = first;
            let cols_of = |from: &From, r: usize| -> Vec<StarCol> {
                (0..from.rels[r].cols.len())
                    .map(|col| StarCol { rel: r, col })
                    .collect()
            };
            let mut chain = cols_of(&from, first);
            for join in &twj.joins {
                use ast::JoinOperator as J;
                let (constraint, left, right) = match &join.join_operator {
                    J::Join(c) | J::Inner(c) | J::CrossJoin(c) | J::StraightJoin(c) => {
                        (c, false, false)
                    }
                    J::Left(c) | J::LeftOuter(c) => (c, true, false),
                    J::Right(c) | J::RightOuter(c) => (c, false, true),
                    other => return Err(unsupported(&format!("{other:?}"))),
                };
                // A left join's ON holding a subquery that reads the
                // join's rows: the inner side as a lateral derived table
                // filtered by the condition (see `Cx::on_lateral_rel`).
                let on_lateral = match constraint {
                    ast::JoinConstraint::On(e) if left && has_subquery(e) => {
                        let mut names: Vec<String> = from
                            .rels
                            .iter()
                            .flat_map(|r| r.names().into_iter().map(str::to_owned))
                            .collect();
                        match &join.relation {
                            ast::TableFactor::Table { .. }
                            | ast::TableFactor::NestedJoin { .. } => {
                                let named = member_names(&join.relation, &mut names).is_ok();
                                let names: Vec<&str> = names.iter().map(String::as_str).collect();
                                (named && crate::lateral::subquery_reads(e, &names)).then_some(e)
                            }
                            _ => None,
                        }
                    }
                    _ => None,
                };
                let rel = if let Some(on) = on_lateral {
                    let nested = match &join.relation {
                        ast::TableFactor::NestedJoin { .. } => {
                            Some(self.relation(&join.relation, true, left, outer)?)
                        }
                        _ => None,
                    };
                    let star: Vec<StarCol> = from.star.iter().chain(&chain).copied().collect();
                    let scope = Scope {
                        rels: &from.rels,
                        star: &star,
                        visible: 0..from.rels.len(),
                        outer,
                    };
                    self.on_lateral_rel(&join.relation, on, &scope, nested)?
                } else if matches!(join.relation, ast::TableFactor::JsonTable { .. }) {
                    let star: Vec<StarCol> = from.star.iter().chain(&chain).copied().collect();
                    let scope = Scope {
                        rels: &from.rels,
                        star: &star,
                        visible: 0..from.rels.len(),
                        outer,
                    };
                    self.json_table_rel(&join.relation, &scope)?
                } else if crate::lateral::is_lateral(&join.relation) {
                    // The right side of a RIGHT JOIN sees nothing of its
                    // join's left side (MySQL: 1054 for such a name).
                    let star: Vec<StarCol> = if right {
                        from.star.clone()
                    } else {
                        from.star.iter().chain(&chain).copied().collect()
                    };
                    let scope = Scope {
                        rels: &from.rels,
                        star: &star,
                        visible: 0..if right { chain_start } else { from.rels.len() },
                        outer,
                    };
                    self.lateral_rel(&join.relation, &scope, left)?
                } else {
                    self.relation(&join.relation, true, left, outer)?
                };
                let r = self.add_rel(&mut from, rel)?;
                let pending = std::mem::take(&mut from.rels[r].pending);
                if right && r - chain_start != 1 {
                    return Err(unsupported(
                        "RIGHT JOIN after another join (write it as a LEFT JOIN)",
                    ));
                }
                let right_cols = match self.nested_star(&join.relation, &from.rels[r])? {
                    Some(shown) => shown
                        .into_iter()
                        .map(|col| StarCol { rel: r, col })
                        .collect(),
                    None => cols_of(&from, r),
                };
                let mut conds = Vec::new();
                match constraint {
                    ast::JoinConstraint::None if swapped(&join.relation) => {
                        chain.splice(0..0, right_cols);
                    }
                    ast::JoinConstraint::None => chain.extend(right_cols),
                    ast::JoinConstraint::On(e) if !left && !right && has_subquery(e) => {
                        chain.extend(right_cols);
                        from.deferred_on.push(e.clone());
                    }
                    // Its condition is the lateral item's own `WHERE`.
                    ast::JoinConstraint::On(_) if on_lateral.is_some() => {
                        if swapped(&join.relation) {
                            chain.splice(0..0, right_cols);
                        } else {
                            chain.extend(right_cols);
                        }
                    }
                    ast::JoinConstraint::On(e) => {
                        if swapped(&join.relation) {
                            // Written as the left side of a RIGHT JOIN:
                            // `*` shows it first.
                            chain.splice(0..0, right_cols);
                        } else {
                            chain.extend(right_cols);
                        }
                        let scope = Scope {
                            rels: &from.rels,
                            star: &chain,
                            visible: chain_start..r + 1,
                            outer,
                        };
                        let mut x = ExprCx::new(&scope, Clause::On);
                        let e = self.expr(e, &mut x)?;
                        exprs::conjuncts(e, &mut conds);
                    }
                    ast::JoinConstraint::Using(_) | ast::JoinConstraint::Natural => {
                        let names: Vec<String> = match constraint {
                            ast::JoinConstraint::Using(names) => names
                                .iter()
                                .map(|n| object_name(n).map(|p| p.join(".")))
                                .collect::<Result<_>>()?,
                            _ => {
                                let mut common = Vec::new();
                                for sc in &chain {
                                    let name = &from.rels[sc.rel].cols[sc.col].name;
                                    if from.rels[r]
                                        .cols
                                        .iter()
                                        .any(|c| c.name.eq_ignore_ascii_case(name))
                                        && !common
                                            .iter()
                                            .any(|c: &String| c.eq_ignore_ascii_case(name))
                                    {
                                        common.push(name.clone());
                                    }
                                }
                                common
                            }
                        };
                        let mut left_used = Vec::new();
                        let mut right_used = Vec::new();
                        for name in &names {
                            let missing = || {
                                SqlError::new(
                                    1054,
                                    "42S22",
                                    format!(
                                        "Unknown column '{name}' in '{}'",
                                        if maria { "FROM" } else { "from clause" }
                                    ),
                                )
                            };
                            let mut found = None;
                            for sc in &chain {
                                if from.rels[sc.rel].cols[sc.col]
                                    .name
                                    .eq_ignore_ascii_case(name)
                                {
                                    if found.is_some() {
                                        return Err(SqlError::new(
                                            1052,
                                            "23000",
                                            format!(
                                                "Column '{name}' in {} is ambiguous",
                                                if maria { "FROM" } else { "from clause" }
                                            ),
                                        ));
                                    }
                                    found = Some(*sc);
                                }
                            }
                            let l = found.ok_or_else(missing)?;
                            // Among the columns `*` shows (a join in
                            // parentheses with `USING` inside shows its
                            // merged column once).
                            let rc = right_cols
                                .iter()
                                .map(|sc| sc.col)
                                .find(|&c| from.rels[r].cols[c].name.eq_ignore_ascii_case(name))
                                .ok_or_else(missing)?;
                            conds.push(Expr::binary(
                                BinOp::Eq,
                                from.rels[l.rel].cols[l.col].expr.clone(),
                                from.rels[r].cols[rc].expr.clone(),
                            ));
                            left_used.push(l);
                            right_used.push(StarCol { rel: r, col: rc });
                        }
                        let left_rest: Vec<StarCol> = chain
                            .iter()
                            .copied()
                            .filter(|sc| !left_used.contains(sc))
                            .collect();
                        let right_rest: Vec<StarCol> = right_cols
                            .iter()
                            .copied()
                            .filter(|sc| !right_used.contains(sc))
                            .collect();
                        chain = if right {
                            right_used
                                .into_iter()
                                .chain(right_rest)
                                .chain(left_rest)
                                .collect()
                        } else {
                            left_used
                                .into_iter()
                                .chain(left_rest)
                                .chain(right_rest)
                                .collect()
                        };
                    }
                }
                if left {
                    // A merged derived table's own conditions belong to
                    // the inner side: they join the ON condition.
                    conds.extend(pending);
                    from.rels[r].outer_on = Some(conds);
                    from.rels[r].outer_dep = Some(r - 1);
                    nullable_cols(&mut from.rels[r]);
                } else if right {
                    from.filters.extend(pending);
                    from.rels[chain_start].outer_on = Some(conds);
                    from.rels[chain_start].outer_dep = Some(r);
                    nullable_cols(&mut from.rels[chain_start]);
                } else {
                    from.filters.extend(pending);
                    let at = from.filters.len();
                    from.on_conds.extend(at..at + conds.len());
                    from.filters.extend(conds);
                }
            }
            from.star.extend(chain);
        }
        Ok(from)
    }

    pub(crate) fn const_u64(&mut self, e: &ast::Expr, scope: &Scope<'_>) -> Result<u64> {
        let mut x = ExprCx::new(scope, Clause::Where);
        let e = self.expr(e, &mut x)?;
        let bad = || {
            SqlError::new(
                1064,
                "42000",
                "You have an error in your SQL syntax near 'LIMIT'",
            )
        };
        if !exprs::is_const(&e) {
            return Err(bad());
        }
        let c = compile(&e, &self.session)?;
        let mut ctx = sprig_exec::Ctx::new(&self.session);
        match c.eval(&mut ctx, &[])? {
            Value::Int(i) if i >= 0 => Ok(i as u64),
            Value::UInt(u) => Ok(u),
            _ => Err(bad()),
        }
    }

    /// Turns `x IN (SELECT ...)` or `[NOT] EXISTS (SELECT ...)` at the top
    /// level of `WHERE` into a semi-join, when the subquery is one block
    /// tied to this one by equalities only. `None` leaves the predicate to
    /// the general path.
    fn semi_join(&mut self, e: &ast::Expr, scope: &Scope<'_>) -> Result<Option<SemiJoin>> {
        let (subquery, anti, outer_exprs) = match e {
            ast::Expr::InSubquery {
                expr,
                subquery,
                negated: false,
            } => {
                let parts: Vec<&ast::Expr> = match &**expr {
                    ast::Expr::Tuple(items) => items.iter().collect(),
                    other => vec![other],
                };
                let mut out = Vec::new();
                for p in parts {
                    let mut x = ExprCx::new(scope, Clause::Where);
                    out.push(self.expr(p, &mut x)?);
                }
                (subquery, false, out)
            }
            ast::Expr::Exists { subquery, negated } => (subquery, *negated, Vec::new()),
            _ => return Ok(None),
        };
        let exists = outer_exprs.is_empty();
        let ast::SetExpr::Select(select) = &*subquery.body else {
            return Ok(None);
        };
        if subquery.with.is_some() || subquery.limit_clause.is_some() || subquery.fetch.is_some() {
            return Ok(None);
        }
        let id = self.next_id();
        let mut block = self.select_block(select, None, None, Some(scope), true, id)?;
        if !block.correlated.is_empty() && (block.grouped || block.distinct) {
            return Err(unsupported("a grouped subquery that reads its outer query"));
        }
        if exists {
            block.items.clear();
            block.order_by.clear();
        } else if block.items.len() != outer_exprs.len() {
            return Err(SqlError::new(
                1241,
                "21000",
                format!("Operand should contain {} column(s)", outer_exprs.len()),
            ));
        }
        let mut keys: Vec<(Expr, usize)> = outer_exprs
            .into_iter()
            .enumerate()
            .map(|(i, e)| (e, i))
            .collect();
        for (outer_e, inner_e) in std::mem::take(&mut block.correlated) {
            keys.push((outer_e, block.items.len()));
            block.items.push(Item {
                name: format!("k{}", block.items.len()),
                expr: inner_e,
                alias: None,
            });
        }
        // One stored table with conditions can be probed by key.
        let simple = (block.rels.len() == 1
            && block.rels[0].outer_on.is_none()
            && block.semis.is_empty()
            && block.applies.is_empty()
            && !block.grouped
            && !block.distinct
            && block.limit.is_none()
            && block.offset == 0)
            .then(|| match &block.rels[0].kind {
                RelKind::Table(table) => Some(SimpleInner {
                    table: table.clone(),
                    alias: block.rels[0].alias.clone(),
                    items: block.items.iter().map(|i| i.expr.clone()).collect(),
                    filters: block.filters.clone(),
                }),
                RelKind::Derived(_) | RelKind::JsonTable(_) | RelKind::Lateral(_) => None,
            })
            .flatten();
        let types = block
            .items
            .iter()
            .map(|i| self.type_of(&i.expr))
            .collect::<Result<Vec<_>>>()?;
        Ok(Some(SemiJoin {
            inner: Derived::lazy(block, types),
            keys,
            anti,
            id,
            simple,
            at: 0,
        }))
    }

    /// Conditions written over a keyed generated column's expression read
    /// the column instead, so its keys serve them: MySQL's functional key
    /// parts (a hidden generated column each) and MariaDB's indexed
    /// virtual columns, as both servers use them (SE1574). A generated
    /// expression that doesn't resolve here is left alone.
    fn read_generated(&mut self, rels: &[Rel], filters: &mut [Expr]) {
        if filters.is_empty() {
            return;
        }
        for (ri, rel) in rels.iter().enumerate() {
            let RelKind::Table(def) = &rel.kind else {
                continue;
            };
            let keyed = |i: usize| {
                def.primary
                    .iter()
                    .chain(&def.indexes)
                    .any(|k| !k.ignored && k.parts.iter().any(|p| p.column == i))
            };
            for (i, c) in def.columns.iter().enumerate() {
                let Some(text) = c.generated.as_deref() else {
                    continue;
                };
                if !keyed(i) {
                    continue;
                }
                let Ok(parsed) = sqlparser::parser::Parser::new(&crate::dialect::SprigMySql)
                    .try_with_sql(text)
                    .and_then(|mut p| p.parse_expr())
                else {
                    continue;
                };
                // The table alone: its own columns, unqualified.
                let star: Vec<StarCol> = (0..rel.cols.len())
                    .map(|col| StarCol { rel: 0, col })
                    .collect();
                let scope = Scope {
                    rels: std::slice::from_ref(&rels[ri]),
                    star: &star,
                    visible: 0..1,
                    outer: None,
                };
                let refs = self.outer_refs;
                let mut x = ExprCx::new(&scope, Clause::Where);
                let resolved = self.expr(&parsed, &mut x);
                self.outer_refs = refs;
                let Ok(g) = resolved else {
                    continue;
                };
                if matches!(g, Expr::Column(_)) {
                    continue;
                }
                // Only where the column holds the expression's values
                // unchanged (a cast to a narrower type would not).
                let Ok(compiled) = compile(&g, &self.session) else {
                    continue;
                };
                let held = sprig_exec::ExprType::of_column_mb3(&c.ty, c.nullable, c.mb3);
                if !holds_unchanged(compiled.ty(), &held) {
                    continue;
                }
                let g = canon(&g);
                let col = table_col(rel.base, i, c);
                for f in filters.iter_mut() {
                    *f = exprs::rewrite(f, &mut |e| (canon(e) == g).then(|| col.clone()));
                }
            }
        }
    }

    /// Resolves one `SELECT` into a block. `order_by` and `limit` are the
    /// enclosing query's, when the `SELECT` is its whole body. With
    /// `tied`, equalities between this block and the outer one are taken
    /// out of `WHERE` into [`Block::correlated`].
    pub(crate) fn select_block(
        &mut self,
        select: &ast::Select,
        order_by: Option<&ast::OrderBy>,
        limit: Option<&ast::LimitClause>,
        outer: Option<&Scope<'_>>,
        tied: bool,
        id: usize,
    ) -> Result<Block> {
        let maria = self.session.persona.is_maria();
        if select.top.is_some()
            || select.into.is_some()
            || !select.lateral_views.is_empty()
            || select.qualify.is_some()
            || !select.cluster_by.is_empty()
            || !select.distribute_by.is_empty()
            || !select.sort_by.is_empty()
        {
            return Err(unsupported("this SELECT clause"));
        }
        let From {
            rels,
            star,
            mut filters,
            deferred_on,
            on_conds,
            ..
        } = {
            // What a merged derived table's columns would be copied into.
            let saved = std::mem::replace(&mut self.refs, names_in(select, order_by));
            let from = self.from_clause(&select.from, outer);
            self.refs = saved;
            from?
        };
        let mut semis = Vec::new();
        let mut correlated = Vec::new();
        let mut applies: Vec<Apply> = Vec::new();
        let mut windows: Vec<WinSpec> = Vec::new();

        // WHERE.
        if let Some(selection) = &select.selection {
            let mut parts = Vec::new();
            split_and(selection, &mut parts);
            for part in parts {
                let scope = Scope {
                    rels: &rels,
                    star: &star,
                    visible: 0..rels.len(),
                    outer,
                };
                // A shape the semi-join doesn't take is left to the
                // expression path (a dependent subquery there).
                let refs = self.outer_refs;
                match self.semi_join(part, &scope) {
                    Ok(Some(mut semi)) => {
                        semi.at = filters.len();
                        semis.push(semi);
                        continue;
                    }
                    Ok(None) => {}
                    Err(e) if e.code == 1235 => self.outer_refs = refs,
                    Err(e) => return Err(e),
                }
                let before = self.outer_refs;
                let mut x = ExprCx::new(&scope, Clause::Where);
                x.applies = Some(&mut applies);
                let e = self.expr(part, &mut x)?;
                if self.outer_refs == before {
                    exprs::conjuncts(e, &mut filters);
                    continue;
                }
                // The conjunct reads the outer block.
                self.outer_refs = before;
                if !tied {
                    return Err(unsupported("a subquery that reads its outer query here"));
                }
                let is_outer = |e: &Expr| {
                    let s = exprs::slots(e);
                    !s.is_empty() && s.iter().all(|x| *x >= OUTER_BASE)
                };
                let is_inner = |e: &Expr| exprs::slots(e).iter().all(|x| *x < OUTER_BASE);
                let down = |e: &Expr| exprs::remap(e, &|s| s - OUTER_BASE);
                match e {
                    Expr::Binary(BinOp::Eq, a, b) if is_outer(&a) && is_inner(&b) => {
                        correlated.push((down(&a), *b));
                    }
                    Expr::Binary(BinOp::Eq, a, b) if is_outer(&b) && is_inner(&a) => {
                        correlated.push((down(&b), *a));
                    }
                    _ => {
                        return Err(unsupported(
                            "a subquery tied to its outer query by more than equalities",
                        ));
                    }
                }
            }
        }
        // Inner joins' ON conditions with a subquery (see `From`).
        for on in &deferred_on {
            let scope = Scope {
                rels: &rels,
                star: &star,
                visible: 0..rels.len(),
                outer,
            };
            let before = self.outer_refs;
            let mut x = ExprCx::new(&scope, Clause::On);
            x.applies = Some(&mut applies);
            let e = self.expr(on, &mut x)?;
            if self.outer_refs != before {
                return Err(unsupported("a subquery that reads its outer query here"));
            }
            exprs::conjuncts(e, &mut filters);
        }
        self.read_generated(&rels, &mut filters);
        let refs_before = self.outer_refs;
        let scope = Scope {
            rels: &rels,
            star: &star,
            visible: 0..rels.len(),
            outer,
        };

        // The select list.
        let mut aggs: Vec<AggSpec> = Vec::new();
        let mut items: Vec<Item> = Vec::new();
        for item in &select.projection {
            match item {
                ast::SelectItem::Wildcard(_) => {
                    if rels.iter().all(|r| r.hidden) {
                        return Err(SqlError::new(1096, "HY000", "No tables used"));
                    }
                    for sc in &star {
                        if rels[sc.rel].hidden || invisible(&rels[sc.rel], sc.col) {
                            continue;
                        }
                        let c = &rels[sc.rel].cols[sc.col];
                        items.push(Item {
                            name: c.name.clone(),
                            expr: c.expr.clone(),
                            alias: Some(c.name.clone()),
                        });
                    }
                }
                ast::SelectItem::QualifiedWildcard(kind, _) => {
                    let ast::SelectItemQualifiedWildcardKind::ObjectName(name) = kind else {
                        return Err(unsupported("this wildcard"));
                    };
                    let parts = object_name(name)?;
                    let table = parts.last().cloned().unwrap_or_default();
                    let (rel, range) = rels
                        .iter()
                        .find_map(|r| r.named(None, &table).map(|range| (r, range)))
                        .ok_or_else(|| {
                            // MariaDB names the database too.
                            let shown = match (maria, parts.len(), self.catalog.default_schema()) {
                                (true, 1, Some(db)) => format!("{db}.{table}"),
                                (true, _, _) => parts.join("."),
                                _ => table.clone(),
                            };
                            SqlError::new(1051, "42S02", format!("Unknown table '{shown}'"))
                        })?;
                    for (ci, c) in rel.cols.iter().enumerate() {
                        if !range.contains(&ci) || invisible(rel, ci) {
                            continue;
                        }
                        items.push(Item {
                            name: c.name.clone(),
                            expr: c.expr.clone(),
                            alias: Some(c.name.clone()),
                        });
                    }
                }
                ast::SelectItem::UnnamedExpr(e) => {
                    let mut x = ExprCx::new(&scope, Clause::Select);
                    x.aggs = Some(&mut aggs);
                    x.applies = Some(&mut applies);
                    x.windows = Some(&mut windows);
                    x.named = &select.named_window;
                    let expr = self.expr(e, &mut x)?;
                    let (name, alias) = match e {
                        ast::Expr::Identifier(i) => (i.value.clone(), Some(i.value.clone())),
                        ast::Expr::CompoundIdentifier(p) => {
                            let n = p.last().map(|i| i.value.clone()).unwrap_or_default();
                            (n.clone(), Some(n))
                        }
                        // `_cs 'text'`: named by its text, as a plain string is.
                        ast::Expr::Prefixed { prefix, value } if prefix.value.starts_with('_') => {
                            match &**value {
                                ast::Expr::Value(v) => match &v.value {
                                    SqlValue::SingleQuotedString(t)
                                    | SqlValue::DoubleQuotedString(t) => (t.clone(), None),
                                    _ => (e.to_string(), None),
                                },
                                _ => (e.to_string(), None),
                            }
                        }
                        other => (other.to_string(), None),
                    };
                    items.push(Item { name, expr, alias });
                }
                ast::SelectItem::ExprWithAlias { expr, alias } => {
                    let mut x = ExprCx::new(&scope, Clause::Select);
                    x.aggs = Some(&mut aggs);
                    x.applies = Some(&mut applies);
                    x.windows = Some(&mut windows);
                    x.named = &select.named_window;
                    let expr = self.expr(expr, &mut x)?;
                    items.push(Item {
                        name: alias.value.clone(),
                        expr,
                        alias: Some(alias.value.clone()),
                    });
                }
                ast::SelectItem::ExprWithAliases { .. } => {
                    return Err(unsupported("several aliases for one expression"));
                }
            }
        }

        let position = |e: &ast::Expr, clause: Clause| -> Result<Option<usize>> {
            let ast::Expr::Value(v) = e else {
                return Ok(None);
            };
            let SqlValue::Number(n, _) = &v.value else {
                return Ok(None);
            };
            match n.parse::<usize>() {
                Ok(p) if p >= 1 && p <= items.len() => Ok(Some(p - 1)),
                _ => Err(unknown_column(n, clause, maria)),
            }
        };

        // GROUP BY.
        let mut group_by = Vec::new();
        let mut rollup = false;
        match &select.group_by {
            ast::GroupByExpr::Expressions(list, modifiers) => {
                match modifiers.as_slice() {
                    [] => {}
                    [ast::GroupByWithModifier::Rollup] if !list.is_empty() => rollup = true,
                    _ => return Err(unsupported("GROUP BY modifiers")),
                }
                for e in list {
                    if let Some(p) = position(e, Clause::GroupBy)? {
                        group_by.push(items[p].expr.clone());
                        continue;
                    }
                    let mut x = ExprCx::new(&scope, Clause::GroupBy);
                    x.items = Some(&items);
                    match self.expr(e, &mut x) {
                        Ok(g) => group_by.push(g),
                        // MySQL names what can't be grouped on.
                        Err(err) if err.code == 1111 && !maria => {
                            return Err(SqlError::new(
                                1056,
                                "42000",
                                format!("Can't group on '{e}'"),
                            ));
                        }
                        Err(err) => return Err(err),
                    }
                }
            }
            ast::GroupByExpr::All(_) => return Err(unsupported("GROUP BY ALL")),
        }
        for g in &group_by {
            if exprs::slots(g)
                .iter()
                .any(|s| *s >= AGG_BASE && *s < OUTER_BASE)
            {
                return Err(SqlError::new(1056, "42000", "Can't group on an aggregate"));
            }
        }

        // HAVING.
        let mut having = None;
        if let Some(h) = &select.having {
            let mut x = ExprCx::new(&scope, Clause::Having);
            x.aggs = Some(&mut aggs);
            x.items = Some(&items);
            x.alias_first = true;
            x.having_group = Some(&group_by);
            having = Some(self.expr(h, &mut x)?);
        }

        // ORDER BY.
        let mut order = Vec::new();
        if let Some(ob) = order_by {
            let ast::OrderByKind::Expressions(list) = &ob.kind else {
                return Err(unsupported("ORDER BY ALL"));
            };
            for o in list {
                if o.with_fill.is_some() || o.options.nulls_first.is_some() {
                    return Err(unsupported("this ORDER BY option"));
                }
                let desc = o.options.sort == Some(ast::OrderBySort::Desc);
                if let Some(p) = position(&o.expr, Clause::OrderBy)? {
                    order.push((items[p].expr.clone(), desc));
                    continue;
                }
                let mut x = ExprCx::new(&scope, Clause::OrderBy);
                x.aggs = Some(&mut aggs);
                x.items = Some(&items);
                x.alias_first = true;
                x.windows = Some(&mut windows);
                // A subquery tied to the row orders by its value per row,
                // as one in the select list (SE1344).
                x.applies = Some(&mut applies);
                x.named = &select.named_window;
                order.push((self.expr(&o.expr, &mut x)?, desc));
            }
        }

        // LIMIT.
        let (mut lim, mut off) = (None, 0);
        match limit {
            None => {}
            Some(ast::LimitClause::LimitOffset {
                limit,
                offset,
                limit_by,
            }) => {
                if !limit_by.is_empty() {
                    return Err(unsupported("LIMIT BY"));
                }
                if let Some(l) = limit {
                    lim = Some(self.const_u64(l, &scope)?);
                }
                if let Some(o) = offset {
                    off = self.const_u64(&o.value, &scope)?;
                }
            }
            Some(ast::LimitClause::OffsetCommaLimit { offset, limit }) => {
                off = self.const_u64(offset, &scope)?;
                lim = Some(self.const_u64(limit, &scope)?);
            }
        }

        let distinct = match &select.distinct {
            None | Some(ast::Distinct::All) => false,
            Some(ast::Distinct::Distinct) => true,
            Some(ast::Distinct::On(_)) => return Err(unsupported("DISTINCT ON")),
        };
        let grouped = !group_by.is_empty() || !aggs.is_empty();
        // Without grouping, HAVING is one more filter.
        if !grouped {
            if let Some(h) = having.take() {
                exprs::conjuncts(h, &mut filters);
            }
        }
        // The aggregates' own types were needed while resolving; check
        // them once more now that every clause is known.
        for a in &aggs {
            let arg = match &a.arg {
                Some(e) => Some(compile(e, &self.session)?),
                None => None,
            };
            Aggregate::new(a.kind, arg, a.distinct, &self.session)?;
        }
        if self.outer_refs != refs_before {
            self.outer_refs = refs_before;
            return Err(unsupported("a subquery that reads its outer query here"));
        }
        // MariaDB doesn't order a rollup.
        if rollup && maria && !order.is_empty() {
            return Err(SqlError::new(
                1221,
                "HY000",
                "Incorrect usage of CUBE/ROLLUP and ORDER BY",
            ));
        }
        Ok(Block {
            rels,
            filters,
            semis,
            applies,
            windows,
            items,
            group_by,
            aggs,
            having,
            order_by: order,
            distinct,
            limit: lim,
            offset: off,
            grouped,
            rollup,
            id,
            correlated,
            on_conds,
        })
    }
}

/// Whether column `col` of `rel` is a table's invisible column, which `*`
/// leaves out (it is still found by name).
fn invisible(rel: &Rel, col: usize) -> bool {
    if let RelKind::Table(t) = &rel.kind {
        t.columns.get(col).is_some_and(|c| c.invisible)
    } else {
        false
    }
}

/// The alias that marks a join in parentheses made from the left side of
/// a `RIGHT JOIN` (no written alias can hold this character).
const RIGHT_MARK: &str = "\u{1}right";

/// Whether a joined item is the left side of a `RIGHT JOIN`, turned round.
fn swapped(tf: &ast::TableFactor) -> bool {
    matches!(tf, ast::TableFactor::NestedJoin { alias: Some(a), .. } if a.name.value == RIGHT_MARK)
}

/// `a JOIN b ON x RIGHT JOIN c ON y ...`: a `RIGHT JOIN` whose left side
/// is more than one item is that side, in parentheses, left-joined to its
/// right side: `c LEFT JOIN (a JOIN b ON x) ON y ...` (the same rows;
/// `*` still shows the columns as written). Applied until no such `RIGHT
/// JOIN` is left. `None`: nothing to turn round.
fn right_chain(twj: &ast::TableWithJoins) -> Option<ast::TableWithJoins> {
    use ast::JoinOperator as J;
    let is_right = |j: &ast::Join| matches!(j.join_operator, J::Right(_) | J::RightOuter(_));
    let mut cur: Option<ast::TableWithJoins> = None;
    loop {
        let t = cur.as_ref().unwrap_or(twj);
        // The first RIGHT JOIN with more than one item on its left (one
        // right after the first item is read as it is).
        let Some(k) = t
            .joins
            .iter()
            .enumerate()
            .skip(1)
            .find(|(_, j)| is_right(j))
            .map(|(k, _)| k)
        else {
            return cur;
        };
        let constraint = match &t.joins[k].join_operator {
            J::Right(c) | J::RightOuter(c) => c.clone(),
            _ => return cur,
        };
        let left = ast::TableWithJoins {
            relation: t.relation.clone(),
            joins: t.joins[..k].to_vec(),
        };
        let mut joins = vec![ast::Join {
            relation: ast::TableFactor::NestedJoin {
                table_with_joins: Box::new(left),
                alias: Some(ast::TableAlias {
                    explicit: false,
                    name: ast::Ident::new(RIGHT_MARK),
                    columns: Vec::new(),
                    at: None,
                }),
            },
            global: false,
            join_operator: J::LeftOuter(constraint),
        }];
        joins.extend(t.joins[k + 1..].iter().cloned());
        cur = Some(ast::TableWithJoins {
            relation: t.joins[k].relation.clone(),
            joins,
        });
    }
}

/// Whether a join in parentheses joins with `USING` or `NATURAL`
/// anywhere inside.
fn using_inside(twj: &ast::TableWithJoins) -> bool {
    use ast::JoinOperator as J;
    let nested = |tf: &ast::TableFactor| match tf {
        ast::TableFactor::NestedJoin {
            table_with_joins, ..
        } => using_inside(table_with_joins),
        _ => false,
    };
    nested(&twj.relation)
        || twj.joins.iter().any(|j| {
            nested(&j.relation)
                || matches!(
                    &j.join_operator,
                    J::Join(c)
                        | J::Inner(c)
                        | J::Left(c)
                        | J::LeftOuter(c)
                        | J::Right(c)
                        | J::RightOuter(c)
                        if matches!(c, ast::JoinConstraint::Using(_) | ast::JoinConstraint::Natural)
                )
        })
}

/// The names of the items of a join in parentheses, as written.
fn member_names(tf: &ast::TableFactor, out: &mut Vec<String>) -> Result<()> {
    match tf {
        ast::TableFactor::Table { name, alias, .. } => {
            let parts = object_name(name)?;
            out.push(match alias {
                Some(a) => a.name.value.clone(),
                None => parts.last().cloned().unwrap_or_default(),
            });
        }
        ast::TableFactor::Derived { alias: Some(a), .. }
        | ast::TableFactor::JsonTable { alias: Some(a), .. } => out.push(a.name.value.clone()),
        ast::TableFactor::NestedJoin {
            table_with_joins, ..
        } => {
            member_names(&table_with_joins.relation, out)?;
            for j in &table_with_joins.joins {
                member_names(&j.relation, out)?;
            }
        }
        other => return Err(unsupported(&format!("{other} in a join in parentheses"))),
    }
    Ok(())
}

impl Cx<'_> {
    /// A join in parentheses that is not a plain list of inner joins (the
    /// inner side of an outer join, say): one item, the join's rows held
    /// as a derived table's, whose members' names still reach their
    /// columns ([`Rel::subs`]).
    fn nested_rel(&mut self, twj: &ast::TableWithJoins) -> Result<Rel> {
        // `USING` / `NATURAL` inside merge columns that `*` then shows
        // once: the item holds every member's columns, and `*` shows the
        // join's (`Self::nested_star`, SE1347).
        let mut names = Vec::new();
        member_names(&twj.relation, &mut names)?;
        for j in &twj.joins {
            member_names(&j.relation, &mut names)?;
        }
        let list: Vec<String> = names
            .iter()
            .map(|n| format!("`{}`.*", n.replace('`', "``")))
            .collect();
        let shell = format!("SELECT {} FROM dual", list.join(", "));
        let mut select = parse_select(&shell)?;
        select.from = vec![twj.clone()];
        let id = self.next_id();
        let block = self.select_block(&select, None, None, None, false, id)?;
        let mut subs = Vec::with_capacity(names.len());
        let mut at = 0usize;
        for n in &names {
            let Some((rel, range)) = block
                .rels
                .iter()
                .find_map(|r| r.named(None, n).map(|range| (r, range)))
            else {
                return Err(unsupported("this join in parentheses"));
            };
            let width = range.clone().filter(|&ci| !invisible(rel, ci)).count();
            let qualified = if rel.subs.is_empty() {
                rel.qualified.clone()
            } else {
                rel.subs
                    .iter()
                    .find(|m| m.alias.eq_ignore_ascii_case(n))
                    .and_then(|m| m.qualified.clone())
            };
            subs.push(SubRel {
                alias: n.clone(),
                qualified,
                cols: at..at + width,
            });
            at += width;
        }
        if at != block.items.len() {
            return Err(unsupported("this join in parentheses"));
        }
        let item_names: Vec<String> = block.items.iter().map(|i| i.name.clone()).collect();
        let types = block
            .items
            .iter()
            .map(|i| self.type_of(&i.expr))
            .collect::<Result<Vec<_>>>()?;
        let cols = derived_cols(0, &item_names, &types);
        Ok(Rel {
            alias: format!("<nested{id}>"),
            shown: format!("<derived{id}>"),
            qualified: None,
            width: cols.len(),
            kind: RelKind::Derived(Derived::lazy(block, types)),
            cols,
            base: 0,
            outer_on: None,
            outer_dep: None,
            pending: Vec::new(),
            hidden: false,
            subs,
            derived_id: Some(id),
        })
    }
}

impl Cx<'_> {
    /// The columns of a join in parentheses `tf` that `*` shows, in its
    /// order, where `USING` or `NATURAL` inside merged some (`None`:
    /// every column, as held): the join planned with `*`, its columns
    /// found among the members' (`rel`, the item made by
    /// [`Self::nested_rel`]).
    fn nested_star(&mut self, tf: &ast::TableFactor, rel: &Rel) -> Result<Option<Vec<usize>>> {
        let ast::TableFactor::NestedJoin {
            table_with_joins, ..
        } = tf
        else {
            return Ok(None);
        };
        if !using_inside(table_with_joins) {
            return Ok(None);
        }
        let slots = |items: &[Item]| -> Vec<Option<usize>> {
            items
                .iter()
                .map(|i| match &i.expr {
                    Expr::Column(c) => Some(c.slot),
                    _ => None,
                })
                .collect()
        };
        // The members' columns as the item holds them, and the join's.
        let list: Vec<String> = rel
            .subs
            .iter()
            .map(|m| format!("`{}`.*", m.alias.replace('`', "``")))
            .collect();
        let mut plan = |list: &str| -> Result<Vec<Option<usize>>> {
            let mut select = parse_select(&format!("SELECT {list} FROM dual"))?;
            select.from = vec![(**table_with_joins).clone()];
            let id = self.next_id();
            let block = self.select_block(&select, None, None, None, false, id)?;
            Ok(slots(&block.items))
        };
        let held = plan(&list.join(", "))?;
        let shown = plan("*")?;
        if held.len() != rel.cols.len() {
            return Err(unsupported("USING or NATURAL inside a join in parentheses"));
        }
        let mut out = Vec::with_capacity(shown.len());
        for s in shown {
            match held.iter().position(|h| s.is_some() && *h == s) {
                Some(p) => out.push(p),
                None => return Err(unsupported("USING or NATURAL inside a join in parentheses")),
            }
        }
        Ok(Some(out))
    }
}

/// A query parsed from text (a shell the planner fills in).
pub(crate) fn parse_query(sql: &str) -> Result<ast::Query> {
    use sqlparser::dialect::MySqlDialect;
    use sqlparser::parser::Parser;
    Parser::parse_sql(&MySqlDialect {}, sql)
        .ok()
        .and_then(|mut v| v.pop())
        .and_then(|s| match s {
            ast::Statement::Query(q) => Some(*q),
            _ => None,
        })
        .ok_or_else(|| unsupported("this join in parentheses"))
}

/// A `SELECT` parsed from text: the shell a nested join is planned in.
fn parse_select(sql: &str) -> Result<ast::Select> {
    use sqlparser::dialect::MySqlDialect;
    use sqlparser::parser::Parser;
    Parser::parse_sql(&MySqlDialect {}, sql)
        .ok()
        .and_then(|mut v| v.pop())
        .and_then(|s| match s {
            ast::Statement::Query(q) => match *q.body {
                ast::SetExpr::Select(sel) => Some(*sel),
                _ => None,
            },
            _ => None,
        })
        .ok_or_else(|| unsupported("this join in parentheses"))
}

/// Whether `op` is an inner join (`JOIN`, `INNER JOIN`, `CROSS JOIN`).
fn inner_join(op: &ast::JoinOperator) -> bool {
    use ast::JoinOperator as J;
    matches!(op, J::Join(_) | J::Inner(_) | J::CrossJoin(_))
}

/// `FROM` items with parenthesized inner joins written out flat: `(a JOIN
/// b ON x) LEFT JOIN c ON y` is `a JOIN b ON x LEFT JOIN c ON y` (the
/// parenthesized joins come first anyway); when every join involved is an
/// inner join, `a JOIN (b JOIN c ON x) ON y` is
/// `a CROSS JOIN b JOIN c ON (x) AND (y)` (the same rows: every condition
/// of inner joins is a condition on their product). `None` when there is
/// no such nesting.
fn flatten_nested(tables: &[ast::TableWithJoins]) -> Option<Vec<ast::TableWithJoins>> {
    use ast::{JoinConstraint, JoinOperator as J, TableFactor};
    let nested = |f: &TableFactor| match f {
        TableFactor::NestedJoin {
            table_with_joins,
            alias: None,
        } if table_with_joins
            .joins
            .iter()
            .all(|j| inner_join(&j.join_operator)) =>
        {
            Some((**table_with_joins).clone())
        }
        _ => None,
    };
    // The first item of a join chain may hold any joins: joins associate
    // to the left, so `(a LEFT JOIN b ON x) JOIN c ON y` is
    // `a LEFT JOIN b ON x JOIN c ON y` as written.
    let first_nested = |f: &TableFactor| match f {
        TableFactor::NestedJoin {
            table_with_joins,
            alias: None,
        } => Some((**table_with_joins).clone()),
        _ => None,
    };
    // Nothing to write out: no copy (a derived table's query can be large).
    let is_nested = |f: &TableFactor| matches!(f, TableFactor::NestedJoin { alias: None, .. });
    if !tables
        .iter()
        .any(|t| is_nested(&t.relation) || t.joins.iter().any(|j| is_nested(&j.relation)))
    {
        return None;
    }
    let mut changed = false;
    let mut out = Vec::with_capacity(tables.len());
    for twj in tables {
        let all_inner = twj.joins.iter().all(|j| inner_join(&j.join_operator));
        let mut cur = twj.clone();
        // The first item: whatever joins follow, its joins come first
        // (left to right), so they can be written out flat.
        while let Some(inner) = first_nested(&cur.relation) {
            let mut joins = inner.joins;
            joins.extend(cur.joins);
            cur = ast::TableWithJoins {
                relation: inner.relation,
                joins,
            };
            changed = true;
        }
        if all_inner {
            let mut joins = Vec::with_capacity(cur.joins.len());
            for j in cur.joins {
                match nested(&j.relation) {
                    Some(inner) => {
                        let on = match &j.join_operator {
                            J::Join(JoinConstraint::On(e)) | J::Inner(JoinConstraint::On(e)) => {
                                Some(e.clone())
                            }
                            J::Join(JoinConstraint::None)
                            | J::Inner(JoinConstraint::None)
                            | J::CrossJoin(JoinConstraint::None) => None,
                            _ => {
                                joins.push(j);
                                continue;
                            }
                        };
                        changed = true;
                        let mut inner_joins = vec![ast::Join {
                            relation: inner.relation,
                            global: false,
                            join_operator: J::CrossJoin(JoinConstraint::None),
                        }];
                        inner_joins.extend(inner.joins);
                        let n = inner_joins.len();
                        for (k, mut ij) in inner_joins.into_iter().enumerate() {
                            if k + 1 == n
                                && let Some(e) = &on
                            {
                                let cond = match &ij.join_operator {
                                    J::Join(JoinConstraint::On(x))
                                    | J::Inner(JoinConstraint::On(x)) => ast::Expr::BinaryOp {
                                        left: Box::new(ast::Expr::Nested(Box::new(x.clone()))),
                                        op: ast::BinaryOperator::And,
                                        right: Box::new(ast::Expr::Nested(Box::new(e.clone()))),
                                    },
                                    _ => e.clone(),
                                };
                                ij.join_operator = J::Join(JoinConstraint::On(cond));
                            }
                            joins.push(ij);
                        }
                    }
                    None => joins.push(j),
                }
            }
            cur.joins = joins;
        }
        out.push(cur);
    }
    changed.then_some(out)
}
