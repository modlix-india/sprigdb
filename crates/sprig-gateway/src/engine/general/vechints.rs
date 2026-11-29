//! Index hints that keep a table's vector indexes out of a statement:
//! `IGNORE INDEX (v)` naming one, or `USE INDEX (...)` / `FORCE INDEX
//! (...)` lists that name none, as on MariaDB. Such a table's
//! `ORDER BY VEC_DISTANCE_*(c, q) LIMIT k` reads every row and is exact.
//! A `USE`/`FORCE` list also keeps out the graph the node may keep on a
//! column by itself (an automatic graph, which no hint can name). A hint
//! `FOR GROUP BY` doesn't count: it doesn't choose how rows are read or
//! ordered.

use std::collections::HashMap;
use std::ops::ControlFlow;

use sqlparser::ast::{
    ObjectNamePart, Statement, TableFactor, TableIndexHintForClause, TableIndexHintType,
    TableIndexHints, Visit, Visitor,
};

use super::names::TableUse;

/// The hints of each table the statement names, by its name and its alias
/// (lower case).
#[derive(Debug, Default)]
pub(crate) struct Hints(HashMap<String, Vec<TableIndexHints>>);

impl Hints {
    /// The hints written in `stmt`.
    pub(crate) fn of(stmt: &Statement) -> Self {
        struct Collect(Hints);
        impl Visitor for Collect {
            type Break = ();
            fn pre_visit_table_factor(&mut self, f: &TableFactor) -> ControlFlow<()> {
                if let TableFactor::Table {
                    name,
                    alias,
                    index_hints,
                    ..
                } = f
                    && !index_hints.is_empty()
                {
                    let mut keys = Vec::with_capacity(2);
                    if let Some(ObjectNamePart::Identifier(i)) = name.0.last() {
                        keys.push(i.value.to_lowercase());
                    }
                    if let Some(a) = alias {
                        keys.push(a.name.value.to_lowercase());
                    }
                    for k in keys {
                        self.0
                            .0
                            .entry(k)
                            .or_default()
                            .extend(index_hints.iter().cloned());
                    }
                }
                ControlFlow::Continue(())
            }
        }
        let mut c = Collect(Self::default());
        let _ = stmt.visit(&mut c);
        c.0
    }

    /// Whether a hint keeps the vector indexes of `t` out. A table named
    /// twice with different hints counts as hinted (the exact plan is
    /// always right).
    pub(crate) fn off(&self, t: &TableUse) -> bool {
        if self.0.is_empty() {
            return false;
        }
        let names = std::iter::once(t.plan.name.to_lowercase()).chain(t.aliases.iter().cloned());
        names
            .filter_map(|n| self.0.get(&n))
            .flatten()
            .any(|h| excludes(h, t.def.vectors.iter().map(|v| v.name.as_str())))
    }
}

/// Whether hint `h` keeps all of `vector_indexes` out.
fn excludes<'a>(h: &TableIndexHints, mut vector_indexes: impl Iterator<Item = &'a str>) -> bool {
    if matches!(h.for_clause, Some(TableIndexHintForClause::GroupBy)) {
        return false;
    }
    let named = |v: &str| {
        h.index_names
            .iter()
            .any(|i| i.value.eq_ignore_ascii_case(v))
    };
    match h.hint_type {
        TableIndexHintType::Ignore => vector_indexes.any(named),
        TableIndexHintType::Use | TableIndexHintType::Force => !vector_indexes.any(named),
    }
}

#[cfg(test)]
mod tests {
    use sqlparser::dialect::MySqlDialect;
    use sqlparser::parser::Parser;

    use super::*;

    fn hints(sql: &str) -> Vec<TableIndexHints> {
        let stmt = Parser::parse_sql(&MySqlDialect {}, sql).unwrap().remove(0);
        let h = Hints::of(&stmt);
        h.0.get("t").cloned().unwrap_or_default()
    }

    fn off(sql: &str) -> bool {
        hints(sql).iter().any(|h| excludes(h, ["ann"].into_iter()))
    }

    #[test]
    fn which_hints_keep_the_vector_index_out() {
        let q = "ORDER BY VEC_DISTANCE_EUCLIDEAN(v, x'00000000') LIMIT 3";
        assert!(!off(&format!("SELECT id FROM db.t {q}")));
        assert!(off(&format!("SELECT id FROM db.t IGNORE INDEX (ann) {q}")));
        assert!(off(&format!(
            "SELECT id FROM db.t IGNORE INDEX (`ANN`, k) {q}"
        )));
        assert!(off(&format!(
            "SELECT id FROM db.t IGNORE INDEX FOR ORDER BY (ann) {q}"
        )));
        assert!(!off(&format!(
            "SELECT id FROM db.t IGNORE INDEX FOR GROUP BY (ann) {q}"
        )));
        assert!(!off(&format!("SELECT id FROM db.t IGNORE INDEX (k) {q}")));
        assert!(off(&format!("SELECT id FROM db.t USE INDEX (k) {q}")));
        assert!(off(&format!("SELECT id FROM db.t USE INDEX () {q}")));
        assert!(!off(&format!("SELECT id FROM db.t FORCE INDEX (ann) {q}")));
        assert!(off(&format!(
            "SELECT id FROM db.t USE INDEX FOR ORDER BY (PRIMARY) {q}"
        )));
        // A table with no declared vector index (only a graph of its own).
        let none = hints(&format!(
            "SELECT id FROM db.t USE INDEX FOR ORDER BY (PRIMARY) {q}"
        ));
        assert!(none.iter().any(|h| excludes(h, std::iter::empty())));
        let ign = hints(&format!("SELECT id FROM db.t IGNORE INDEX (ann) {q}"));
        assert!(!ign.iter().any(|h| excludes(h, std::iter::empty())));
        assert!(off(&format!("SELECT id FROM db.t FORCE INDEX (k) {q}")));
        // By alias too.
        let stmt = Parser::parse_sql(
            &MySqlDialect {},
            &format!("SELECT x.id FROM db.t AS x IGNORE INDEX (ann) {q}"),
        )
        .unwrap()
        .remove(0);
        assert!(Hints::of(&stmt).0.contains_key("x"));
    }
}
