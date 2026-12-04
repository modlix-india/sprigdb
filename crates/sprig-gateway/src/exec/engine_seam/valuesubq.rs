//! `INSERT` and `REPLACE ... VALUES` whose values are scalar subqueries,
//! with or without `ON DUPLICATE KEY UPDATE c = (SELECT ..)` (SE1472):
//! each subquery is planned and run first, in the statement's
//! transaction, and the statement binds with their values in their
//! places, as the servers read an uncorrelated scalar subquery once.
//!
//! ```text
//! text:     engine_bind → Bound::InsertValues → insert_values_rows → the
//!           INSERT's plan, run as any INSERT's
//! prepare:  refused (39960), as INSERT ... SELECT
//! ```
//!
//! Only a value that is a subquery as a whole is taken. A subquery that
//! names the target table (the servers differ there: MySQL refuses it with
//! 1093), that refers to the inserted row, or that sits inside another
//! expression keeps the statement's 39960.

use std::ops::ControlFlow;
use std::sync::Arc;

use sprig_catalog::TenantCatalog;
use sprig_common::ids::DbId;
use sprig_common::{Result, SprigError};
use sqlparser::ast::{
    Expr, Insert, ObjectName, ObjectNamePart, OnInsert, Query, SetExpr, Statement, TableObject,
    Value, visit_relations,
};

use super::PassSession;
use crate::engine::expr::{BytesAs, CExpr, reads_numbers};
use crate::engine::general::General;
use crate::engine::plan::{self, BindCtx, CatalogNames, OnDup, Op, Plan};
use crate::engine::row::Datum;
use crate::engine::{catalog, not_on_engine};
use crate::pipeline::ExecCtx;

/// An `INSERT ... VALUES` (or `REPLACE`) with its whole-value scalar
/// subqueries taken out and `?` in their places, and the subqueries in
/// the order of those `?`s (the rows' values, then `ON DUPLICATE KEY
/// UPDATE`'s). `None`: no such subquery, or one this path doesn't take.
pub(super) fn lift(stmt: &Statement) -> Option<(Insert, Vec<Query>)> {
    let Statement::Insert(ins) = stmt else {
        return None;
    };
    let TableObject::TableName(name) = &ins.table else {
        return None;
    };
    let target = last_name(name)?;
    let mut ins = ins.clone();
    let mut out = Vec::new();
    let source = ins.source.as_deref_mut()?;
    let SetExpr::Values(values) = &mut *source.body else {
        return None;
    };
    for row in &mut values.rows {
        for e in &mut row.content {
            take(e, &mut out);
        }
    }
    if let Some(OnInsert::DuplicateKeyUpdate(sets)) = &mut ins.on {
        for a in sets {
            take(&mut a.value, &mut out);
        }
    }
    if out.is_empty() || out.iter().any(|q| names_table(q, &target)) {
        return None;
    }
    Some((ins, out))
}

/// The last part of `n`, unquoted.
fn last_name(n: &ObjectName) -> Option<String> {
    match n.0.last()? {
        ObjectNamePart::Identifier(i) => Some(i.value.clone()),
        ObjectNamePart::Function(_) => None,
    }
}

/// Whether `q` reads a table named `target` (in any database).
fn names_table(q: &Query, target: &str) -> bool {
    visit_relations(q, |n| match last_name(n) {
        Some(t) if t.eq_ignore_ascii_case(target) => ControlFlow::Break(()),
        _ => ControlFlow::Continue(()),
    })
    .is_break()
}

/// When `e` is a scalar subquery as a whole (in parentheses or not), moves
/// it to `out` and leaves `?`.
fn take(e: &mut Expr, out: &mut Vec<Query>) {
    fn whole(e: &Expr) -> Option<&Query> {
        match e {
            Expr::Nested(x) => whole(x),
            Expr::Subquery(q) => Some(q),
            _ => None,
        }
    }
    if let Some(q) = whole(e) {
        out.push(q.clone());
        *e = Expr::Value(Value::Placeholder("?".to_owned()).with_empty_span());
    }
}

/// Puts the subqueries' values in place of `p`'s parameters: a byte string
/// as the subquery's column reads (SE1312: a hexadecimal literal's value
/// as its bytes' number, any other byte string as its text).
fn put_values(p: &mut Plan, vals: &[(Datum, BytesAs)]) {
    let def = Arc::clone(&p.table);
    let value = |n: usize, ci: Option<usize>| -> Option<CExpr> {
        let (d, how) = vals.get(n)?;
        let lit = CExpr::Lit(d.clone());
        let numbers = ci
            .and_then(|ci| def.columns.get(ci))
            .is_some_and(reads_numbers);
        Some(
            if numbers && *how != BytesAs::Number && matches!(d, Datum::Bytes(_)) {
                CExpr::Binary(Box::new(lit), *how)
            } else {
                lit
            },
        )
    };
    if let Op::Insert {
        cols, rows, on_dup, ..
    } = &mut p.op
    {
        for row in rows {
            for (pos, x) in row.iter_mut().enumerate() {
                if let Some(x) = x {
                    let ci = cols.get(pos).copied();
                    subst(x, &|n| value(n, ci));
                }
            }
        }
        if let OnDup::Update(sets, _) = on_dup {
            for (ci, x) in sets {
                let ci = *ci;
                subst(x, &|n| value(n, Some(ci)));
            }
        }
    }
    p.params = 0;
    p.param_types.clear();
}

/// `expr` with each parameter `value` gives a value for replaced by it.
fn subst(expr: &mut CExpr, value: &dyn Fn(usize) -> Option<CExpr>) {
    match expr {
        CExpr::Param(n) => {
            if let Some(v) = value(*n) {
                *expr = v;
            }
        }
        CExpr::Cmp(_, lhs, rhs, _)
        | CExpr::And(lhs, rhs)
        | CExpr::Or(lhs, rhs)
        | CExpr::Xor(lhs, rhs)
        | CExpr::Arith(_, lhs, rhs) => {
            subst(lhs, value);
            subst(rhs, value);
        }
        CExpr::Not(inner)
        | CExpr::IsNull(inner, _)
        | CExpr::Neg(inner)
        | CExpr::Binary(inner, _) => {
            subst(inner, value);
        }
        CExpr::In(lhs, list, _, _) => {
            subst(lhs, value);
            for item in list {
                subst(item, value);
            }
        }
        CExpr::Between(operand, low, high, _, _) => {
            subst(operand, value);
            subst(low, value);
            subst(high, value);
        }
        CExpr::Col(_) | CExpr::Lit(_) | CExpr::Exec(_) | CExpr::Now { .. } => {}
    }
}

impl PassSession {
    /// `INSERT ... VALUES` with scalar subqueries ([`lift`]): runs each
    /// subquery (checked as a `SELECT`) and gives the insert's plan with
    /// their values.
    ///
    /// # Errors
    /// 1241 for a subquery of more than one column, 1242 for one of more
    /// than one row; the subqueries' and the bind's.
    pub(super) async fn insert_values_rows(
        &mut self,
        cx: &mut ExecCtx<'_>,
        cat: &Arc<TenantCatalog>,
        current: Option<DbId>,
        x: (Insert, Vec<General>),
    ) -> Result<Box<Plan>> {
        let (ins, gs) = x;
        let sv = self.engine_vars(cx);
        let mut vals = Vec::with_capacity(gs.len());
        for g in &gs {
            self.general_checks(cat, g)?;
            let rows = self
                .general_run(cat.tenant.0, g, &[], &sv, Arc::clone(cx.session.handle()))
                .await?;
            if rows.columns.len() != 1 {
                return Err(SprigError::standard(
                    1241,
                    *b"21000",
                    "Operand should contain 1 column(s)".to_owned(),
                ));
            }
            if rows.rows.len() > 1 {
                return Err(SprigError::standard(
                    1242,
                    *b"21000",
                    "Subquery returns more than 1 row".to_owned(),
                ));
            }
            let how = if rows.columns[0].ty.hex {
                BytesAs::Number
            } else {
                BytesAs::Text
            };
            let d = rows
                .rows
                .into_iter()
                .next()
                .and_then(|r| r.into_iter().next())
                .unwrap_or(Datum::Null);
            vals.push((d, how));
        }
        let Some(eng) = catalog::of(cat) else {
            return Err(not_on_engine("INSERT ... VALUES with a subquery"));
        };
        let names = CatalogNames {
            cat,
            eng,
            lower_case: self
                .tenant
                .as_deref()
                .is_some_and(crate::tenant::session::TenantSession::lower_case_table_names),
        };
        let bcx = BindCtx {
            tenant: cat.tenant,
            names: &names,
            current,
            backslash: true, // the engine's text is default-mode SQL (engine_text)
        };
        let Some(mut p) = plan::bind(&bcx, &Statement::Insert(ins))? else {
            return Err(not_on_engine("INSERT ... VALUES with a subquery"));
        };
        put_values(&mut p, &vals);
        Ok(Box::new(p))
    }
}
