//! `EXPLAIN` of a partitioned table (`PARTITION BY`): each table step names
//! the partitions it reads, pruned by the table's own conditions on the
//! partitioning columns whichever key the step reads, as both servers
//! prune them; storage says which partitions hold the ranges
//! (`Storage::partitioning`, `Storage::partitions`), and only a described
//! plan (or one planned with `PlanOptions::describe`) asks. MariaDB's
//! `EXPLAIN PARTITIONS` shows them after `table`.

#![allow(clippy::unwrap_used)]

use std::ops::Bound;
use std::sync::{Arc, Mutex};

use sprig_engine::row::{ColumnType, Value};
use sprig_exec::ops::Row;
use sprig_exec::{Ctx, Persona, Result, Session};
use sprig_plan::access::{Counters, Fetch, KeyRange, RowCursor, Storage};
use sprig_plan::catalog::{Catalog, ColumnDef, IndexDef, IndexPart, KeyId, TableDef};
use sprig_plan::dialect::SprigMySql;
use sprig_plan::mem::MemDb;
use sprig_plan::{ExplainRow, Plan, PlanOptions, Planner};
use sqlparser::parser::Parser;

fn table(name: &str) -> TableDef {
    TableDef {
        schema: "d".into(),
        name: name.into(),
        columns: vec![
            ColumnDef::new("id", ColumnType::int(false)).not_null(),
            ColumnDef::new("v", ColumnType::int(false)),
        ],
        primary: Some(IndexDef::new("PRIMARY", true, vec![IndexPart::asc(0)])),
        indexes: vec![IndexDef::new("k_v", false, vec![IndexPart::asc(1)])],
    }
}

/// `h` (partitioned by `HASH (id) PARTITIONS 4`) and `u` (not), 2,000
/// rows each.
fn base() -> MemDb {
    let mut db = MemDb::new("d");
    for t in ["h", "u"] {
        db.create_table(table(t));
        for i in 1..=2_000i64 {
            db.insert(t, vec![Value::Int(i), Value::Int(i % 50)])
                .unwrap();
        }
    }
    db
}

struct Cat(Arc<TableDef>, Arc<TableDef>);

impl Catalog for Cat {
    fn table(&self, _schema: &str, name: &str) -> Option<Arc<TableDef>> {
        match name {
            "h" => Some(Arc::clone(&self.0)),
            "u" => Some(Arc::clone(&self.1)),
            _ => None,
        }
    }
    fn default_schema(&self) -> Option<String> {
        Some("d".into())
    }
}

/// Storage over the in-memory tables that partitions `h` by `HASH (id)`
/// into p0 to p3, and keeps the ranges it was asked about.
struct Parted {
    mem: MemDb,
    asked: Mutex<Vec<Option<Vec<KeyRange>>>>,
}

impl Storage for Parted {
    fn table_rows(&self, table: &TableDef) -> u64 {
        self.mem.table_rows(table)
    }
    fn rows_in_range(&self, table: &TableDef, key: KeyId, range: &KeyRange) -> u64 {
        self.mem.rows_in_range(table, key, range)
    }
    fn rows_per_key(&self, table: &TableDef, key: KeyId, parts: usize) -> Option<f64> {
        self.mem.rows_per_key(table, key, parts)
    }
    fn get(&self, table: &TableDef, key: &[Value], counters: &Counters) -> Result<Option<Row>> {
        self.mem.get(table, key, counters)
    }
    fn scan(
        &self,
        table: &TableDef,
        key: KeyId,
        ranges: Vec<KeyRange>,
        reverse: bool,
        fetch: Fetch,
        counters: Arc<Counters>,
    ) -> Result<Box<dyn RowCursor>> {
        self.mem.scan(table, key, ranges, reverse, fetch, counters)
    }
    fn partitioning(&self, table: &TableDef) -> Option<Vec<usize>> {
        (table.name == "h").then(|| vec![0])
    }
    fn partitions(&self, table: &TableDef, ranges: Option<&[KeyRange]>) -> Vec<String> {
        assert_eq!(table.name, "h");
        self.asked
            .lock()
            .unwrap()
            .push(ranges.map(<[KeyRange]>::to_vec));
        let all = || (0..4).map(|p| format!("p{p}")).collect();
        let Some(ranges) = ranges else { return all() };
        let mut hit = [false; 4];
        for r in ranges {
            match (&r.start, &r.end) {
                (Bound::Included(a), Bound::Included(b)) if a == b && a.len() == 1 => {
                    let Value::Int(id) = a[0] else { return all() };
                    hit[usize::try_from(id.rem_euclid(4)).unwrap()] = true;
                }
                _ => return all(),
            }
        }
        (0..4)
            .filter(|&p| hit[p])
            .map(|p| format!("p{p}"))
            .collect()
    }
}

struct Explained {
    rows: Vec<ExplainRow>,
    plan_columns: Vec<String>,
    first: Option<Vec<Value>>,
    asked: Vec<Option<Vec<KeyRange>>>,
}

fn run(sql: &str, persona: Persona, describe: bool) -> Explained {
    let cat = Cat(Arc::new(table("h")), Arc::new(table("u")));
    let store = Arc::new(Parted {
        mem: base(),
        asked: Mutex::new(Vec::new()),
    });
    let session = Session::new(persona);
    let stmt = Parser::parse_sql(&SprigMySql, sql).unwrap().remove(0);
    let storage: Arc<dyn Storage> = store.clone();
    let mut planner = Planner::new(&cat, storage, &session);
    planner.options = PlanOptions {
        describe,
        ..PlanOptions::for_persona(persona)
    };
    let mut plan: Plan = planner.plan(&stmt, &[]).unwrap();
    let mut ctx = Ctx::new(&session);
    let first = plan.source.next(&mut ctx).unwrap();
    while plan.source.next(&mut ctx).unwrap().is_some() {}
    let out = Explained {
        rows: plan.explain.clone(),
        plan_columns: plan.columns.iter().map(|c| c.name.clone()).collect(),
        first,
        asked: store.asked.lock().unwrap().clone(),
    };
    drop(plan);
    out
}

fn explain(sql: &str) -> Explained {
    run(sql, Persona::MariaDb, false)
}

fn step<'a>(rows: &'a [ExplainRow], t: &str) -> &'a ExplainRow {
    rows.iter()
        .find(|r| r.table.as_deref() == Some(t))
        .unwrap_or_else(|| panic!("no step for {t}: {rows:?}"))
}

const ALL: [&str; 4] = ["p0", "p1", "p2", "p3"];

#[test]
fn a_scan_reads_every_partition_and_a_point_its_own() {
    let e = explain("EXPLAIN SELECT * FROM h");
    assert_eq!(step(&e.rows, "h").partitions(), ALL);
    assert_eq!(e.asked, vec![None], "no condition: any row");
    let e = explain("EXPLAIN SELECT * FROM h WHERE id = 6");
    assert_eq!(step(&e.rows, "h").partitions(), ["p2"]);
    let e = explain("EXPLAIN SELECT * FROM h WHERE id IN (1, 5, 9, 13)");
    assert_eq!(step(&e.rows, "h").partitions(), ["p1"]);
    // Not partitioned: nothing.
    let e = explain("EXPLAIN SELECT * FROM u WHERE id = 6");
    assert!(step(&e.rows, "u").partitions().is_empty());
    assert!(step(&e.rows, "u").parts.is_none());
}

#[test]
fn pruning_follows_the_conditions_not_the_key_read() {
    // The secondary key is read; the conditions on `id` still prune.
    let e = explain("EXPLAIN SELECT * FROM h WHERE v = 7 AND id IN (2, 6)");
    let h = step(&e.rows, "h");
    assert_eq!(h.partitions(), ["p2"], "{h:?}");
    let e = explain("EXPLAIN SELECT * FROM h WHERE v = 7 AND id < 3");
    let ranges = e.asked[0].clone().expect("the ranges of id");
    assert_eq!(ranges.len(), 1, "{ranges:?}");
    assert_eq!(ranges[0].end, Bound::Excluded(vec![Value::Int(3)]));
    // A condition the ranges can't hold (an OR with another column):
    // any row.
    let e = explain("EXPLAIN SELECT * FROM h WHERE id = 6 OR v = 1");
    assert_eq!(step(&e.rows, "h").partitions(), ALL);
}

#[test]
fn a_join_lookup_reads_every_partition() {
    let e = explain("EXPLAIN SELECT u.id, h.v FROM u JOIN h ON h.id = u.v WHERE u.id < 3");
    let h = step(&e.rows, "h");
    assert_eq!(h.access.as_deref(), Some("eq_ref"), "{:?}", e.rows);
    assert_eq!(h.partitions(), ALL);
    assert!(step(&e.rows, "u").parts.is_none());
}

#[test]
fn only_a_described_plan_asks_unless_told_to() {
    let e = run("SELECT * FROM h WHERE id = 6", Persona::MariaDb, false);
    assert!(e.asked.is_empty());
    assert!(e.rows.iter().all(|r| r.parts.is_none()));
    // `ANALYZE FORMAT=JSON` plans with `describe`.
    let e = run("SELECT * FROM h WHERE id = 6", Persona::MariaDb, true);
    assert_eq!(step(&e.rows, "h").partitions(), ["p2"]);
}

#[test]
fn mariadbs_explain_partitions_has_the_column_after_table() {
    let e = explain("EXPLAIN PARTITIONS SELECT * FROM h WHERE id = 7");
    assert_eq!(e.plan_columns.len(), 11, "{:?}", e.plan_columns);
    assert_eq!(e.plan_columns[3], "partitions");
    let row = e.first.unwrap();
    assert_eq!(row[2], Value::str("h"));
    assert_eq!(row[3], Value::str("p3"));
    let e = explain("EXPLAIN PARTITIONS SELECT * FROM u");
    assert_eq!(e.first.unwrap()[3], Value::Null);
    // Without it: MariaDB's ten columns.
    let e = explain("EXPLAIN SELECT * FROM h");
    assert_eq!(e.plan_columns.len(), 10);
    // The MySQL port's own form (`EXPLAIN EXTENDED`, which 3306 sends):
    // a partitioned table's partitions in the last column.
    let e = run("EXPLAIN EXTENDED SELECT * FROM h", Persona::MySql, false);
    assert_eq!(e.plan_columns.len(), 12, "{:?}", e.plan_columns);
    assert_eq!(e.plan_columns[11], "partitions");
    assert_eq!(e.first.unwrap()[11], Value::str("p0,p1,p2,p3"));
}
