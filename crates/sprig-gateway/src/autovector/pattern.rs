//! Which query patterns are nearest-neighbour searches a graph would
//! serve: the planner's vector path, read from a pattern's normalized text.
//!
//! ```text
//! SELECT ... FROM [db.]t [alias] [WHERE ...]
//!   ORDER BY VEC_DISTANCE_EUCLIDEAN|COSINE(col, <no column>) [ASC] [, ...]
//!   LIMIT n [OFFSET m]
//! one stored table, no join, no GROUP BY, no DISTINCT, no window;
//! the column may be qualified by the table or its alias
//! ```
//!
//! The same conditions as the planner's vector path, so a graph made for a
//! pattern is one its statements read. Normalized texts carry `?` for
//! literals and `(...)` for `IN` lists; both parse.

// One parse, step after step; object names have one other kind of part.
#![allow(
    clippy::too_many_lines,
    clippy::match_wildcard_for_single_variants,
    clippy::many_single_char_names
)]

use sprig_exec::VecMetric;
use sqlparser::ast::{
    Expr, FunctionArg, FunctionArgExpr, FunctionArguments, GroupByExpr, ObjectNamePart,
    OrderByKind, OrderBySort, SetExpr, Statement, TableFactor, Value,
};
use sqlparser::dialect::MySqlDialect;
use sqlparser::parser::Parser;

/// A nearest-neighbour search pattern.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct VecPattern {
    /// The table's database when the text names it (normalized texts
    /// qualify every table).
    pub db: Option<String>,
    pub table: String,
    pub column: String,
    pub metric: VecMetric,
    /// `LIMIT` + `OFFSET` when literal; `None` for `?`.
    pub k: Option<u64>,
}

fn ident_last(e: &Expr) -> Option<(Option<String>, String)> {
    match e {
        Expr::Identifier(i) => Some((None, i.value.clone())),
        Expr::CompoundIdentifier(v) => {
            let n = v.len();
            let col = v.last()?.value.clone();
            let qual = (n >= 2).then(|| v[n - 2].value.clone());
            Some((qual, col))
        }
        Expr::Nested(x) => ident_last(x),
        _ => None,
    }
}

fn reads_column(e: &Expr) -> bool {
    let mut found = false;
    let _ = sqlparser::ast::visit_expressions(e, |x| {
        if matches!(x, Expr::Identifier(_) | Expr::CompoundIdentifier(_)) {
            found = true;
            return std::ops::ControlFlow::Break(());
        }
        std::ops::ControlFlow::Continue(())
    });
    found
}

fn number(e: &Expr) -> Option<u64> {
    match e {
        Expr::Value(v) => match &v.value {
            Value::Number(n, _) => n.parse().ok(),
            _ => None,
        },
        _ => None,
    }
}

/// The search `text` is, if it is one (module docs).
pub(crate) fn parse(text: &str) -> Option<VecPattern> {
    // Cheap test first: most patterns are not.
    let upper = text.to_ascii_uppercase();
    if !upper.contains("VEC_DISTANCE_") || !upper.contains("LIMIT") {
        return None;
    }
    let sql = text.replace("(...)", "(?)");
    let mut stmts = Parser::parse_sql(&MySqlDialect {}, &sql).ok()?;
    if stmts.len() != 1 {
        return None;
    }
    let Statement::Query(q) = stmts.pop()? else {
        return None;
    };
    if q.with.is_some() {
        return None;
    }
    let SetExpr::Select(sel) = q.body.as_ref() else {
        return None;
    };
    if sel.from.len() != 1
        || !sel.from[0].joins.is_empty()
        || sel.distinct.is_some()
        || sel.having.is_some()
        || !sel.named_window.is_empty()
        || !matches!(&sel.group_by, GroupByExpr::Expressions(g, _) if g.is_empty())
    {
        return None;
    }
    let TableFactor::Table { name, alias, .. } = &sel.from[0].relation else {
        return None;
    };
    let parts: Vec<String> = name
        .0
        .iter()
        .filter_map(|p| match p {
            ObjectNamePart::Identifier(i) => Some(i.value.clone()),
            _ => None,
        })
        .collect();
    let (db, table) = match parts.as_slice() {
        [t] => (None, t.clone()),
        [d, t] => (Some(d.clone()), t.clone()),
        _ => return None,
    };
    let ob = q.order_by.as_ref()?;
    let OrderByKind::Expressions(items) = &ob.kind else {
        return None;
    };
    let first = items.first()?;
    if matches!(first.options.sort, Some(OrderBySort::Desc)) {
        return None;
    }
    let Expr::Function(f) = &first.expr else {
        return None;
    };
    let fname = f.name.0.last().and_then(|p| match p {
        ObjectNamePart::Identifier(i) => Some(i.value.to_ascii_uppercase()),
        _ => None,
    })?;
    let metric = VecMetric::of_function(&fname)?;
    let FunctionArguments::List(l) = &f.args else {
        return None;
    };
    let args: Vec<&Expr> = l
        .args
        .iter()
        .filter_map(|a| match a {
            FunctionArg::Unnamed(FunctionArgExpr::Expr(e)) => Some(e),
            _ => None,
        })
        .collect();
    let [a, b] = args.as_slice() else {
        return None;
    };
    let (col, other) = match (ident_last(a), ident_last(b)) {
        (Some(c), None) => (c, *b),
        (None, Some(c)) => (c, *a),
        _ => return None,
    };
    if reads_column(other) {
        return None;
    }
    // A qualifier must be the table or its alias.
    if let Some(qual) = &col.0 {
        let ok = qual.eq_ignore_ascii_case(&table)
            || alias
                .as_ref()
                .is_some_and(|a| a.name.value.eq_ignore_ascii_case(qual));
        if !ok {
            return None;
        }
    }
    let (limit, offset) = match &q.limit_clause {
        Some(sqlparser::ast::LimitClause::LimitOffset {
            limit: Some(l),
            offset,
            limit_by,
        }) if limit_by.is_empty() => (number(l), offset.as_ref().map(|o| number(&o.value))),
        Some(sqlparser::ast::LimitClause::OffsetCommaLimit { offset, limit }) => {
            (number(limit), Some(number(offset)))
        }
        _ => return None,
    };
    let k = match (limit, offset) {
        (Some(l), None) => Some(l),
        (Some(l), Some(Some(o))) => Some(l.saturating_add(o)),
        _ => None,
    };
    Some(VecPattern {
        db,
        table,
        column: col.1,
        metric,
        k,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn p(t: &str) -> Option<VecPattern> {
        parse(t)
    }

    #[test]
    fn searches_are_found() {
        let x = p("SELECT id, title FROM shop.product WHERE category = ? ORDER BY VEC_DISTANCE_COSINE(embedding, VEC_FROMTEXT(?)) LIMIT ?")
            .unwrap_or_else(|| panic!("found"));
        assert_eq!(x.db.as_deref(), Some("shop"));
        assert_eq!(
            (x.table.as_str(), x.column.as_str()),
            ("product", "embedding")
        );
        assert_eq!(x.metric, VecMetric::Cosine);
        assert_eq!(x.k, None);
        let y = p("SELECT p.id FROM shop.product p ORDER BY VEC_DISTANCE_EUCLIDEAN(?, p.emb) ASC LIMIT 10")
            .unwrap_or_else(|| panic!("found"));
        assert_eq!(
            (y.column.as_str(), y.metric, y.k),
            ("emb", VecMetric::Euclidean, Some(10))
        );
        let z = p("SELECT id FROM t WHERE c IN (...) ORDER BY vec_distance_euclidean(t.v, ?) LIMIT 5 OFFSET 5")
            .unwrap_or_else(|| panic!("found"));
        assert_eq!((z.db, z.k), (None, Some(10)));
    }

    #[test]
    fn other_statements_are_not() {
        for t in [
            "SELECT id FROM t ORDER BY id LIMIT 10",
            "SELECT id FROM t ORDER BY VEC_DISTANCE_COSINE(v, ?) DESC LIMIT 10",
            "SELECT id FROM t ORDER BY VEC_DISTANCE_COSINE(v, ?)",
            "SELECT id FROM t ORDER BY VEC_DISTANCE_COSINE(v, w) LIMIT 3",
            "SELECT id FROM t ORDER BY VEC_DISTANCE(v, ?) LIMIT 3",
            "SELECT a.id FROM t a JOIN u b ON a.id = b.id ORDER BY VEC_DISTANCE_COSINE(a.v, ?) LIMIT 3",
            "SELECT cat, COUNT(*) FROM t GROUP BY cat ORDER BY VEC_DISTANCE_COSINE(v, ?) LIMIT 3",
            "SELECT DISTINCT id FROM t ORDER BY VEC_DISTANCE_COSINE(v, ?) LIMIT 3",
            "SELECT id FROM t ORDER BY VEC_DISTANCE_COSINE(other.v, ?) LIMIT 3",
            "UPDATE t SET a = ? ORDER BY VEC_DISTANCE_COSINE(v, ?) LIMIT 3",
            "SELECT id FROM t ORDER BY 1 LIMIT 3",
        ] {
            assert_eq!(p(t), None, "{t}");
        }
    }
}
