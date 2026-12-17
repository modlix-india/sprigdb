//! `EXPLAIN` of a split table: each table step names the shards it reads
//! (its partitions) and where each is read, as storage reports them
//! (`Storage::placement`), and only when the plan is described.

#![allow(clippy::unwrap_used)]

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use sprig_engine::row::{ColumnType, Value};
use sprig_exec::ops::Row;
use sprig_exec::{Ctx, Persona, Result, Session};
use sprig_plan::access::{Counters, Fetch, KeyRange, Placement, RowCursor, ShardRead, Storage};
use sprig_plan::catalog::{Catalog, ColumnDef, IndexDef, IndexPart, KeyId, TableDef};
use sprig_plan::mem::MemDb;
use sprig_plan::{ExplainRow, Planner};
use sqlparser::dialect::MySqlDialect;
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

/// `big` (split into shards 2 to 5; a row's shard is `2 + id % 4`) and
/// `small` (not split), 2,000 rows each.
fn base() -> MemDb {
    let mut db = MemDb::new("d");
    for t in ["big", "small"] {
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
            "big" => Some(Arc::clone(&self.0)),
            "small" => Some(Arc::clone(&self.1)),
            _ => None,
        }
    }
    fn default_schema(&self) -> Option<String> {
        Some("d".into())
    }
}

/// Storage over the in-memory tables that places `big` in four shards,
/// shards 3 and 5 led on node 2.
struct Split {
    mem: MemDb,
    asked: AtomicU64,
}

fn shard(s: u32) -> ShardRead {
    ShardRead {
        shard: s,
        remote: (s % 2 == 1).then_some(2),
    }
}

impl Storage for Split {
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
    fn placement(&self, table: &TableDef, key: KeyId, ranges: &[KeyRange]) -> Option<Placement> {
        self.asked.fetch_add(1, Ordering::SeqCst);
        if table.name != "big" {
            return None;
        }
        // A point of the whole primary key is in one shard; anything else
        // reads every shard.
        let point = match (key, ranges) {
            (KeyId::Primary, [r]) if r.is_point(1) => match &r.start {
                std::ops::Bound::Included(v) => match v[0] {
                    Value::Int(id) => Some(2 + u32::try_from(id % 4).unwrap()),
                    _ => None,
                },
                _ => None,
            },
            _ => None,
        };
        let shards = match point {
            Some(s) => vec![shard(s)],
            None => (2..=5).map(shard).collect(),
        };
        Some(Placement {
            shards,
            pushed: Vec::new(),
        })
    }
}

/// The plan's rows for `sql`, and how many times storage was asked where.
fn explain(sql: &str) -> (Vec<ExplainRow>, u64) {
    let cat = Cat(Arc::new(table("big")), Arc::new(table("small")));
    let store = Arc::new(Split {
        mem: base(),
        asked: AtomicU64::new(0),
    });
    let session = Session::new(Persona::MariaDb);
    let stmt = Parser::parse_sql(&MySqlDialect {}, sql).unwrap().remove(0);
    let storage: Arc<dyn Storage> = store.clone();
    let mut plan = Planner::new(&cat, storage, &session)
        .plan(&stmt, &[])
        .unwrap();
    let mut ctx = Ctx::new(&session);
    while plan.source.next(&mut ctx).unwrap().is_some() {}
    let rows = plan.explain.clone();
    drop(plan);
    (rows, store.asked.load(Ordering::SeqCst))
}

fn step<'a>(rows: &'a [ExplainRow], t: &str) -> &'a ExplainRow {
    rows.iter()
        .find(|r| r.table.as_deref() == Some(t))
        .unwrap_or_else(|| panic!("no step for {t}: {rows:?}"))
}

const ALL: [&str; 4] = ["shard2", "shard3", "shard4", "shard5"];

#[test]
fn a_scan_of_a_split_table_reads_every_shard() {
    for sql in [
        "EXPLAIN SELECT * FROM big",
        "EXPLAIN SELECT * FROM big WHERE id > 1500",
        "EXPLAIN SELECT id FROM big WHERE v = 7",
    ] {
        let (rows, _) = explain(sql);
        let r = step(&rows, "big");
        assert_eq!(r.partitions(), ALL, "{sql}: {r:?}");
        assert_eq!(
            r.remote_reads(),
            vec![(2, vec!["shard3".to_owned(), "shard5".to_owned()])],
            "{sql}"
        );
    }
    // The secondary key is what is read.
    let (rows, _) = explain("EXPLAIN SELECT id FROM big WHERE v = 7");
    assert_eq!(step(&rows, "big").key.as_deref(), Some("k_v"));
}

#[test]
fn a_primary_key_point_reads_its_one_shard() {
    let (rows, _) = explain("EXPLAIN SELECT * FROM big WHERE id = 6");
    let r = step(&rows, "big");
    assert_eq!(r.access.as_deref(), Some("const"), "{r:?}");
    assert_eq!(r.partitions(), ["shard4"]);
    assert!(r.remote_reads().is_empty());
    let (rows, _) = explain("EXPLAIN SELECT * FROM big WHERE id = 7");
    let r = step(&rows, "big");
    assert_eq!(r.partitions(), ["shard5"]);
    assert_eq!(r.remote_reads(), vec![(2, vec!["shard5".to_owned()])]);
}

#[test]
fn a_join_lookup_into_a_split_table_reads_every_shard() {
    let (rows, _) =
        explain("EXPLAIN SELECT s.id, b.v FROM small s JOIN big b ON b.id = s.id WHERE s.v = 3");
    let b = step(&rows, "b");
    assert_eq!(b.access.as_deref(), Some("eq_ref"), "{rows:?}");
    assert_eq!(b.partitions(), ALL);
    let s = step(&rows, "s");
    assert!(s.placement.is_none() && s.partitions().is_empty(), "{s:?}");
}

#[test]
fn only_a_described_plan_asks_where() {
    let (_, asked) = explain("SELECT COUNT(*) FROM big");
    assert_eq!(asked, 0);
    let (_, asked) = explain("EXPLAIN SELECT COUNT(*) FROM big");
    assert!(asked >= 1);
}
