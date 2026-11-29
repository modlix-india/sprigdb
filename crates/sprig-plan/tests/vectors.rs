//! The vector path: `ORDER BY VEC_DISTANCE_*(c, const) LIMIT k` reads the
//! rows a host's vector index finds (here an exact stand-in that counts the
//! calls) and ranks them by the statement's own sort; the table's own
//! conditions are checked on the candidates while planning, the list grows
//! until enough pass, and the statement falls back to reading every row
//! when the index can't answer. `EXPLAIN` shows MariaDB's vector key row.

#![allow(
    clippy::unwrap_used,
    clippy::cast_precision_loss,
    clippy::cast_sign_loss
)]

use std::sync::{Arc, Mutex};

use sprig_engine::row::{ColumnType, Value};
use sprig_exec::ops::Row;
use sprig_exec::{
    Ctx, Persona, Result, Session, SqlError, VecHits, VecMetric, VecSpec, VectorIndexes,
};
use sprig_plan::Planner;
use sprig_plan::access::{Counters, Fetch, KeyRange, RowCursor, Storage};
use sprig_plan::catalog::{ColumnDef, IndexDef, IndexPart, KeyId, TableDef};
use sprig_plan::mem::MemDb;
use sqlparser::dialect::MySqlDialect;
use sqlparser::parser::Parser;

const N: i64 = 2_000;
const DIMS: usize = 8;

fn vec_of(i: i64) -> Vec<f32> {
    let mut x = (i as u64).wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1;
    (0..DIMS)
        .map(|_| {
            x ^= x << 13;
            x ^= x >> 7;
            x ^= x << 17;
            (x >> 40) as f32 / (1u64 << 24) as f32
        })
        .collect()
}

fn bytes(v: &[f32]) -> Vec<u8> {
    v.iter().flat_map(|x| x.to_le_bytes()).collect()
}

fn hex(b: &[u8]) -> String {
    use std::fmt::Write as _;
    b.iter().fold(String::new(), |mut s, x| {
        let _ = write!(s, "{x:02x}");
        s
    })
}

fn l2(a: &[f32], b: &[f32]) -> f64 {
    a.iter()
        .zip(b)
        .map(|(x, y)| (f64::from(*x) - f64::from(*y)).powi(2))
        .sum::<f64>()
        .sqrt()
}

/// The index stand-in: exact nearest by Euclidean distance over every row,
/// for column `v` only.
#[derive(Debug, Default)]
struct Fake {
    asked: Mutex<Vec<usize>>,
    /// Keys nearer than every row that the statement can't see (rows
    /// committed after its view).
    ghosts: usize,
    /// The graph holds only this many rows (a stale graph).
    holds: Option<usize>,
}

impl VectorIndexes for Fake {
    fn nearest(
        &self,
        spec: &VecSpec,
        q: &[f32],
        want: usize,
        _ef: usize,
    ) -> std::result::Result<Option<VecHits>, SqlError> {
        if spec.column != "v" || spec.metric != VecMetric::Euclidean {
            return Ok(None);
        }
        self.asked.lock().unwrap().push(want);
        let mut all: Vec<(f64, i64)> = (0..N).map(|i| (l2(q, &vec_of(i)), i)).collect();
        all.sort_by(|a, b| a.0.total_cmp(&b.0).then(a.1.cmp(&b.1)));
        let ghosts = (0..self.ghosts).map(|g| (-1.0, N + 10_000 + i64::try_from(g).unwrap()));
        let mut all: Vec<(f64, i64)> = ghosts.chain(all).collect();
        if let Some(h) = self.holds {
            all.truncate(h);
        }
        Ok(Some(VecHits {
            index: "vi".into(),
            more: want < all.len(),
            keys: all
                .into_iter()
                .take(want)
                .map(|(_, i)| vec![Value::Int(i)])
                .collect(),
        }))
    }
}

/// Storage over the in-memory table, optionally holding writes of its own.
struct Store {
    mem: MemDb,
    def: TableDef,
    pending: bool,
}

impl Storage for Store {
    fn pending_writes(&self) -> bool {
        self.pending
    }
    fn table_rows(&self, _t: &TableDef) -> u64 {
        self.mem.table_rows(&self.def)
    }
    fn rows_in_range(&self, _t: &TableDef, key: KeyId, range: &KeyRange) -> u64 {
        self.mem.rows_in_range(&self.def, key, range)
    }
    fn rows_per_key(&self, _t: &TableDef, key: KeyId, parts: usize) -> Option<f64> {
        self.mem.rows_per_key(&self.def, key, parts)
    }
    fn get(&self, _t: &TableDef, key: &[Value], counters: &Counters) -> Result<Option<Row>> {
        self.mem.get(&self.def, key, counters)
    }
    fn scan(
        &self,
        _t: &TableDef,
        key: KeyId,
        ranges: Vec<KeyRange>,
        reverse: bool,
        fetch: Fetch,
        counters: Arc<Counters>,
    ) -> Result<Box<dyn RowCursor>> {
        self.mem
            .scan(&self.def, key, ranges, reverse, fetch, counters)
    }
}

fn table() -> (MemDb, TableDef) {
    let def = TableDef {
        schema: "d".into(),
        name: "t".into(),
        columns: vec![
            ColumnDef::new("id", ColumnType::int(false)).not_null(),
            ColumnDef::new("cat", ColumnType::int(false)),
            ColumnDef::new(
                "v",
                ColumnType::VarBinary {
                    bytes: u32::try_from(DIMS * 4).unwrap(),
                },
            ),
        ],
        primary: Some(IndexDef::new("PRIMARY", true, vec![IndexPart::asc(0)])),
        indexes: vec![],
    };
    let mut db = MemDb::new("d");
    db.create_table(def.clone());
    for i in 0..N {
        db.insert(
            "t",
            vec![
                Value::Int(i),
                Value::Int(i % 10),
                Value::Bytes(bytes(&vec_of(i)).into()),
            ],
        )
        .unwrap();
    }
    (db, def)
}

struct Run {
    rows: Vec<i64>,
    explain: Vec<String>,
    asked: Vec<usize>,
}

fn run(sql: &str, pending: bool) -> Run {
    run_with(sql, pending, Fake::default())
}

fn run_with(sql: &str, pending: bool, fake: Fake) -> Run {
    let (mem, def) = table();
    let cat = {
        let (m, _) = table();
        m
    };
    let store: Arc<dyn Storage> = Arc::new(Store { mem, def, pending });
    let fake = Arc::new(fake);
    let mut session = Session::new(Persona::MariaDb);
    session.info.vectors = Some(Arc::clone(&fake) as Arc<dyn VectorIndexes>);
    let stmt = Parser::parse_sql(&MySqlDialect {}, sql).unwrap().remove(0);
    let mut plan = Planner::new(&cat, store, &session)
        .plan(&stmt, &[])
        .unwrap();
    let mut ctx = Ctx::new(&session);
    let mut rows = Vec::new();
    while let Some(r) = plan.source.next(&mut ctx).unwrap() {
        if let Value::Int(i) = r[0] {
            rows.push(i);
        }
    }
    let explain = plan
        .explain
        .iter()
        .map(|r| {
            format!(
                "{}:{}:{}:{}:{}",
                r.access.as_deref().unwrap_or("-"),
                r.key.as_deref().unwrap_or("-"),
                r.key_len.as_deref().unwrap_or("-"),
                r.rows.map_or_else(|| "-".to_owned(), |n| n.to_string()),
                r.extra.join(";")
            )
        })
        .collect();
    let asked = fake.asked.lock().unwrap().clone();
    Run {
        rows,
        explain,
        asked,
    }
}

fn exact(q: &[f32], k: usize, keep: impl Fn(i64) -> bool) -> Vec<i64> {
    let mut all: Vec<(f64, i64)> = (0..N)
        .filter(|i| keep(*i))
        .map(|i| (l2(q, &vec_of(i)), i))
        .collect();
    all.sort_by(|a, b| a.0.total_cmp(&b.0).then(a.1.cmp(&b.1)));
    all.into_iter().take(k).map(|x| x.1).collect()
}

fn qlit() -> (Vec<f32>, String) {
    let q = vec_of(99_999);
    let lit = format!("X'{}'", hex(&bytes(&q)));
    (q, lit)
}

#[test]
fn order_by_distance_limit_reads_the_index_rows() {
    let (q, lit) = qlit();
    let r = run(
        &format!("SELECT id FROM t ORDER BY VEC_DISTANCE_EUCLIDEAN(v, {lit}) LIMIT 7"),
        false,
    );
    assert_eq!(r.rows, exact(&q, 7, |_| true));
    assert_eq!(r.asked, vec![7]);
    // MariaDB's row: an index read of the vector key, its length 4n + 2,
    // the limit's rows, no sort shown.
    assert_eq!(
        r.explain,
        vec![format!("index:vi:{}:7:", DIMS * 4 + 2)],
        "{:?}",
        r.explain
    );
    // The constant may come first, and OFFSET counts.
    let r = run(
        &format!("SELECT id FROM t ORDER BY VEC_DISTANCE_EUCLIDEAN({lit}, v) LIMIT 3 OFFSET 4"),
        false,
    );
    assert_eq!(r.rows, exact(&q, 7, |_| true)[4..].to_vec());
    assert_eq!(r.asked, vec![7]);
}

#[test]
fn conditions_are_checked_on_candidates_and_the_list_grows() {
    let (q, lit) = qlit();
    let r = run(
        &format!(
            "SELECT id FROM t WHERE cat = 3 ORDER BY VEC_DISTANCE_EUCLIDEAN(v, {lit}) LIMIT 10"
        ),
        false,
    );
    assert_eq!(r.rows, exact(&q, 10, |i| i % 10 == 3));
    // 10 asked, too few passed; 40 asked, about 4 per 10 pass... until 10.
    assert!(
        r.asked.len() >= 2 && r.asked[0] == 10 && r.asked[1] == 40,
        "{:?}",
        r.asked
    );
    assert!(
        r.explain[0].starts_with("index:vi:") && r.explain[0].ends_with("Using where"),
        "{:?}",
        r.explain
    );
    // A condition no row passes: the list grows to the cap, then every row
    // is read (an empty answer, never a short wrong one).
    let r = run(
        &format!(
            "SELECT id FROM t WHERE cat = 77 ORDER BY VEC_DISTANCE_EUCLIDEAN(v, {lit}) LIMIT 10"
        ),
        false,
    );
    assert!(r.rows.is_empty());
}

#[test]
fn other_shapes_read_every_row() {
    let (q, lit) = qlit();
    for sql in [
        format!("SELECT id FROM t ORDER BY VEC_DISTANCE_EUCLIDEAN(v, {lit}) DESC LIMIT 5"),
        format!("SELECT id FROM t ORDER BY VEC_DISTANCE_EUCLIDEAN(v, {lit})"),
        format!("SELECT id FROM t ORDER BY VEC_DISTANCE_COSINE(v, {lit}) LIMIT 5"),
    ] {
        let r = run(&sql, false);
        assert!(r.explain[0].starts_with("ALL:"), "{sql}: {:?}", r.explain);
    }
    // The same answer by the scan.
    let r = run(
        &format!("SELECT id FROM t ORDER BY VEC_DISTANCE_COSINE(v, {lit}) LIMIT 5"),
        false,
    );
    assert_eq!(r.rows.len(), 5);
    // A transaction holding its own writes: every row.
    let r = run(
        &format!("SELECT id FROM t ORDER BY VEC_DISTANCE_EUCLIDEAN(v, {lit}) LIMIT 5"),
        true,
    );
    assert!(r.explain[0].starts_with("ALL:"), "{:?}", r.explain);
    assert!(r.asked.is_empty());
    assert_eq!(r.rows, exact(&q, 5, |_| true));
}

#[test]
fn rows_the_statement_cannot_see_do_not_count() {
    let (q, lit) = qlit();
    // 20 keys nearer than any row, none of them visible to the statement
    // (committed after its view): the list grows past them.
    let r = run_with(
        &format!("SELECT id FROM t ORDER BY VEC_DISTANCE_EUCLIDEAN(v, {lit}) LIMIT 10"),
        false,
        Fake {
            ghosts: 20,
            ..Fake::default()
        },
    );
    assert_eq!(r.rows, exact(&q, 10, |_| true));
    assert_eq!(r.asked, vec![10, 40], "{:?}", r.asked);
    assert!(r.explain[0].starts_with("index:"), "{:?}", r.explain);
}

#[test]
fn a_short_graph_or_an_impure_condition_reads_every_row() {
    let (q, lit) = qlit();
    // The graph holds 5 rows of 2,000 (stale): every row is read.
    let r = run_with(
        &format!("SELECT id FROM t ORDER BY VEC_DISTANCE_EUCLIDEAN(v, {lit}) LIMIT 10"),
        false,
        Fake {
            holds: Some(5),
            ..Fake::default()
        },
    );
    assert!(r.explain[0].starts_with("ALL:"), "{:?}", r.explain);
    assert_eq!(r.rows, exact(&q, 10, |_| true));
    // A condition with effects of its own isn't run once per candidate.
    let r = run(
        &format!(
            "SELECT id FROM t WHERE cat = 3 AND id >= RAND() - 1 ORDER BY VEC_DISTANCE_EUCLIDEAN(v, {lit}) LIMIT 10"
        ),
        false,
    );
    assert!(
        r.asked.is_empty() && r.explain[0].starts_with("ALL:"),
        "{:?}",
        r.explain
    );
    assert_eq!(r.rows, exact(&q, 10, |i| i % 10 == 3));
}
