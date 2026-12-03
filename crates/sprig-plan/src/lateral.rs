//! `LATERAL` derived tables (MySQL 8.4; MariaDB has none: 1064).
//!
//! A lateral derived table may read the `FROM` items before it. It is
//! resolved once with those names recorded, as a dependent subquery is
//! (each reads as a typed `NULL`, which checks the names and gives the
//! columns' types), and joined after the items it reads: for each row so
//! far its query is planned again with the names bound to that row's
//! values ([`LateralInner`]), and its rows are joined to the row. One that
//! reads no earlier item is an ordinary derived table.

use std::rc::Rc;
use std::sync::Arc;

use sprig_engine::row::Value;
use sprig_exec::ops::{InnerSource, Memory, Row};
use sprig_exec::{Compiled, Ctx, Expr, ExprType, Result, Session, SqlError};
use sqlparser::ast;

use crate::access::Storage;
use crate::catalog::Catalog;
use crate::dependent::{BoundOuter, Recording};
use crate::plan::{Cx, PlanOptions};
use crate::resolve::{Rel, RelKind, Scope, derived_cols, scope_id, unsupported};

/// What a lateral derived table needs to be planned again for each row.
pub(crate) struct LateralRel {
    pub(crate) query: Rc<ast::Query>,
    /// The earlier items' names it reads (lower-case parts), in key order.
    pub(crate) names: Vec<Vec<String>>,
    /// Each name's value, over the earlier items' slots.
    pub(crate) keys: Vec<Expr>,
    pub(crate) key_types: Vec<ExprType>,
    /// Its columns' types.
    pub(crate) types: Vec<ExprType>,
    pub(crate) catalog: Arc<dyn Catalog>,
    pub(crate) storage: Arc<dyn Storage>,
    pub(crate) session: Session,
    pub(crate) params: Vec<Value>,
    pub(crate) options: PlanOptions,
    pub(crate) memory: Arc<Memory>,
    pub(crate) ctes: Vec<Rc<crate::recursive::CteDef>>,
    pub(crate) parent: Option<Rc<BoundOuter>>,
}

/// The rows of a lateral derived table, made again for each outer row
/// (the last outer values and their rows are kept: consecutive rows with
/// the same values don't plan the query again).
pub(crate) struct LateralInner {
    pub(crate) rel: Rc<LateralRel>,
    /// The keys, over the outer row.
    pub(crate) keys: Vec<Compiled>,
    pub(crate) last: Option<(Vec<Value>, Vec<Row>)>,
    pub(crate) pos: usize,
}

impl LateralInner {
    fn rows(&self, ctx: &mut Ctx<'_>, vals: &[Value]) -> Result<Vec<Row>> {
        let rel = &*self.rel;
        let bound = Rc::new(BoundOuter {
            names: rel
                .names
                .iter()
                .zip(vals)
                .zip(&rel.key_types)
                .map(|((n, v), t)| (n.clone(), Expr::Typed(Box::new((v.clone(), *t)))))
                .collect(),
            parent: rel.parent.clone(),
        });
        let mut cx = Cx::detached(
            &*rel.catalog,
            rel.storage.clone(),
            rel.session.clone(),
            &rel.params,
            rel.options.clone(),
            rel.memory.clone(),
            rel.ctes.clone(),
            Some(bound),
        );
        let mut planned = cx.query(&rel.query, None, "DERIVED")?;
        let mut out = Vec::new();
        while let Some(r) = planned.source.next(ctx)? {
            out.push(r);
        }
        Ok(out)
    }
}

impl InnerSource for LateralInner {
    fn open(&mut self, ctx: &mut Ctx<'_>, outer: &[Value]) -> Result<()> {
        let mut vals = Vec::with_capacity(self.keys.len());
        for k in &self.keys {
            vals.push(k.eval(ctx, outer)?);
        }
        self.pos = 0;
        if self.last.as_ref().is_some_and(|(v, _)| *v == vals) {
            return Ok(());
        }
        let rows = self.rows(ctx, &vals)?;
        self.last = Some((vals, rows));
        Ok(())
    }

    fn next(&mut self, _: &mut Ctx<'_>) -> Result<Option<Row>> {
        let row = self
            .last
            .as_ref()
            .and_then(|(_, rows)| rows.get(self.pos).cloned());
        self.pos += 1;
        Ok(row)
    }

    fn types(&self) -> Vec<ExprType> {
        self.rel.types.clone()
    }
}

impl Cx<'_> {
    /// `[LEFT] JOIN LATERAL (query) alias [(columns)]`: `scope` is the
    /// items before it. `inner`: the inner side of a left join.
    pub(crate) fn lateral_rel(
        &mut self,
        tf: &ast::TableFactor,
        scope: &Scope<'_>,
        inner: bool,
    ) -> Result<Rel> {
        let ast::TableFactor::Derived {
            subquery, alias, ..
        } = tf
        else {
            return Err(unsupported("this LATERAL item"));
        };
        if self.session.persona.is_maria() {
            let text: String = format!("({subquery})").chars().take(80).collect();
            return Err(SqlError::new(
                1064,
                "42000",
                format!(
                    "You have an error in your SQL syntax; check the manual that corresponds to \
                     your MariaDB server version for the right syntax to use near '{text}' at \
                     line 1"
                ),
            ));
        }
        let Some(alias) = alias else {
            return Err(SqlError::new(
                1248,
                "42000",
                "Every derived table must have its own alias",
            ));
        };
        let columns: Vec<String> = alias.columns.iter().map(|c| c.name.value.clone()).collect();
        let Some(catalog) = self.catalog.shared() else {
            return Err(unsupported("a LATERAL derived table here"));
        };
        // Its names that the items before it answer are recorded, not
        // counted as reads of an enclosing query.
        let refs_before = self.outer_refs;
        self.recording.push(Recording {
            boundary: scope_id(scope),
            uses: Vec::new(),
        });
        let planned = self.query(subquery, Some(scope), "DEPENDENT DERIVED");
        let rec = self.recording.pop();
        self.outer_refs = refs_before;
        let planned = planned?;
        let uses = rec.map(|r| r.uses).unwrap_or_default();
        if uses.is_empty() {
            return self.derived_rel(subquery, &columns, alias.name.value.clone(), true, inner);
        }
        let maria = self.session.persona.is_maria();
        crate::recursive::check_column_list(maria, columns.len(), planned.types.len())?;
        let mut names = planned.names.clone();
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
        let mut keys = Vec::with_capacity(uses.len());
        let mut key_types = Vec::with_capacity(uses.len());
        let mut key_names = Vec::with_capacity(uses.len());
        for (n, e) in uses {
            key_types.push(self.type_of(&e)?);
            keys.push(e);
            key_names.push(n);
        }
        let types = planned.types.clone();
        let cols = derived_cols(0, &names, &types);
        let lat = LateralRel {
            query: Rc::new((**subquery).clone()),
            names: key_names,
            keys,
            key_types,
            types,
            catalog,
            storage: self.storage.clone(),
            session: self.session.clone(),
            params: self.params.to_vec(),
            options: self.options.clone(),
            memory: self.memory.clone(),
            ctes: self.ctes.clone(),
            parent: self.bound_outer.clone(),
        };
        let shown = alias.name.value.clone();
        Ok(Rel {
            alias: shown.clone(),
            shown,
            qualified: None,
            width: cols.len(),
            kind: RelKind::Lateral(Rc::new(lat)),
            cols,
            base: 0,
            outer_on: None,
            outer_dep: None,
            pending: Vec::new(),
            hidden: false,
            subs: Vec::new(),
            derived_id: Some(planned.id),
        })
    }
}

/// Whether a `FROM` item is a `LATERAL` derived table.
pub(crate) fn is_lateral(tf: &ast::TableFactor) -> bool {
    matches!(tf, ast::TableFactor::Derived { lateral: true, .. })
}
