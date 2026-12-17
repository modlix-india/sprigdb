//! Rows read by whole primary keys (`id IN (...)`, a full-text search's
//! rows): read a batch of keys at a time through `Storage::get_many`, in the
//! keys' order, except where the storage locks the rows it reads: there one
//! key at a time, so only the rows the statement takes are locked (SE2405).

#![allow(clippy::unwrap_used)]

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

use sprig_engine::row::{ColumnType, Value};
use sprig_exec::ops::Row;
use sprig_exec::{Ctx, Persona, Result, Session};
use sprig_plan::Planner;
use sprig_plan::access::{Counters, Fetch, KeyRange, RowCursor, Storage};
use sprig_plan::catalog::{Catalog, ColumnDef, IndexDef, IndexPart, KeyId, TableDef};
use sprig_plan::mem::MemDb;
use sqlparser::dialect::MySqlDialect;
use sqlparser::parser::Parser;

/// `t(id, v)`: ids 1 to 5,000 (enough that the planner reads 22 keys
/// by key, not the whole table).
fn base() -> (MemDb, Arc<TableDef>) {
    let def = TableDef {
        schema: "d".into(),
        name: "t".into(),
        columns: vec![
            ColumnDef::new("id", ColumnType::int(false)).not_null(),
            ColumnDef::new("v", ColumnType::int(false)),
        ],
        primary: Some(IndexDef::new("PRIMARY", true, vec![IndexPart::asc(0)])),
        indexes: vec![],
    };
    let mut db = MemDb::new("d");
    db.create_table(def.clone());
    for i in 1..=5_000i64 {
        db.insert("t", vec![Value::Int(i), Value::Int(i * 10)])
            .unwrap();
    }
    (db, Arc::new(def))
}

struct Cat(Arc<TableDef>);

impl Catalog for Cat {
    fn table(&self, _schema: &str, name: &str) -> Option<Arc<TableDef>> {
        (name == "t").then(|| Arc::clone(&self.0))
    }
    fn default_schema(&self) -> Option<String> {
        Some("d".into())
    }
}

/// Storage over the in-memory table that counts its point reads.
struct Counting {
    mem: MemDb,
    locks: bool,
    gets: AtomicU64,
    /// The size of each `get_many`.
    many: Mutex<Vec<usize>>,
}

impl Storage for Counting {
    fn table_rows(&self, table: &TableDef) -> u64 {
        self.mem.table_rows(table)
    }
    fn rows_in_range(&self, table: &TableDef, key: KeyId, range: &KeyRange) -> u64 {
        self.mem.rows_in_range(table, key, range)
    }
    fn rows_per_key(&self, table: &TableDef, key: KeyId, parts: usize) -> Option<f64> {
        self.mem.rows_per_key(table, key, parts)
    }
    fn locks_rows(&self, _table: &TableDef) -> bool {
        self.locks
    }
    fn get(&self, table: &TableDef, key: &[Value], counters: &Counters) -> Result<Option<Row>> {
        self.gets.fetch_add(1, Ordering::SeqCst);
        self.mem.get(table, key, counters)
    }
    fn get_many(
        &self,
        table: &TableDef,
        keys: &[Vec<Value>],
        counters: &Counters,
    ) -> Result<Vec<Option<Row>>> {
        self.many.lock().unwrap().push(keys.len());
        keys.iter()
            .map(|k| self.mem.get(table, k, counters))
            .collect()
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
}

/// The rows' ids, the single gets and the batches read.
fn run(sql: &str, locks: bool) -> (Vec<i64>, u64, Vec<usize>) {
    let (mem, def) = base();
    let cat = Cat(def);
    let store = Arc::new(Counting {
        mem,
        locks,
        gets: AtomicU64::new(0),
        many: Mutex::new(Vec::new()),
    });
    let session = Session::new(Persona::MariaDb);
    let stmt = Parser::parse_sql(&MySqlDialect {}, sql).unwrap().remove(0);
    let storage: Arc<dyn Storage> = store.clone();
    let mut plan = Planner::new(&cat, storage, &session)
        .plan(&stmt, &[])
        .unwrap();
    let mut ctx = Ctx::new(&session);
    let mut ids = Vec::new();
    while let Some(r) = plan.source.next(&mut ctx).unwrap() {
        let Value::Int(id) = r[0] else {
            panic!("{r:?}")
        };
        ids.push(id);
    }
    drop(plan);
    let many = store.many.lock().unwrap().clone();
    (ids, store.gets.load(Ordering::SeqCst), many)
}

/// 22 keys, two without a row, in no order.
const KEYS: &str =
    "7, 9300, 1, 24, 13, 2, 19, 5, 22, 11, 3, 9400, 17, 9, 21, 4, 15, 8, 23, 6, 12, 10";

fn want() -> Vec<i64> {
    let mut w: Vec<i64> = KEYS
        .split(", ")
        .map(|k| k.parse().unwrap())
        .filter(|k| *k <= 5_000)
        .collect();
    w.sort_unstable();
    w
}

#[test]
fn rows_by_key_are_read_a_batch_at_a_time() {
    let (ids, gets, many) = run(&format!("SELECT id, v FROM t WHERE id IN ({KEYS})"), false);
    let mut sorted = ids.clone();
    sorted.sort_unstable();
    assert_eq!(sorted, want());
    assert_eq!(gets, 0, "no key read alone");
    assert_eq!(many, vec![22], "the 22 keys in one read");
    let (ids, _, many) = run(
        &format!("SELECT id, v FROM t WHERE id IN ({KEYS}) ORDER BY id DESC"),
        false,
    );
    let mut w = want();
    w.reverse();
    assert_eq!(ids, w, "the order");
    assert_eq!(many.iter().sum::<usize>(), 22);
    // 400 keys: 32 first, then 256 at a time.
    let keys: Vec<String> = (1..=400).rev().map(|i| i.to_string()).collect();
    let (ids, gets, many) = run(
        &format!("SELECT id, v FROM t WHERE id IN ({})", keys.join(", ")),
        false,
    );
    assert_eq!(ids.len(), 400);
    assert_eq!(gets, 0, "no key read alone");
    assert_eq!(many, vec![32, 256, 112]);
}

#[test]
fn locked_rows_by_key_are_read_one_at_a_time() {
    let (ids, gets, many) = run(
        &format!("SELECT id FROM t WHERE id IN ({KEYS}) ORDER BY id LIMIT 2"),
        true,
    );
    assert_eq!(ids, vec![1, 2]);
    assert!(many.is_empty(), "a locking read took a batch: {many:?}");
    assert_eq!(gets, 2, "only the rows taken are read (and locked)");
}
