//! Hybrid search: `ORDER BY SPRIG_HYBRID(MATCH ..., VEC_DISTANCE_*(..)) DESC
//! LIMIT k` against a reference computed here from the same rows: both
//! lists over the rows the conditions keep, the first `candidates` of each
//! (ties by key), then reciprocal rank or score fusion. The host's indexes
//! are stand-ins: a full-text search whose score is the number of query
//! words a row holds (many ties), and an exact vector "index" that counts
//! its calls.

#![allow(
    clippy::unwrap_used,
    clippy::cast_precision_loss,
    clippy::cast_sign_loss,
    clippy::cast_possible_truncation
)]

use std::sync::{Arc, Mutex};

use sprig_engine::keys::collation::Collation;
use sprig_engine::row::{ColumnType, Value};
use sprig_exec::ops::Row;
use sprig_exec::{
    Ctx, FtSpec, FullText, Persona, Result, Session, SqlError, VecHits, VecMetric, VecSpec,
    VectorIndexes,
};
use sprig_plan::Planner;
use sprig_plan::access::{Counters, Fetch, KeyRange, RowCursor, Storage};
use sprig_plan::catalog::{ColumnDef, IndexDef, IndexPart, KeyId, TableDef};
use sprig_plan::mem::MemDb;
use sqlparser::dialect::MySqlDialect;
use sqlparser::parser::Parser;

const N: i64 = 3_000;
const DIMS: usize = 8;
const WORDS: [&str; 12] = [
    "red", "blue", "shoe", "boot", "trail", "road", "kids", "sale", "wool", "rain", "light", "dark",
];

fn rng(i: i64, salt: u64) -> u64 {
    let mut x = (i as u64 ^ salt).wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1;
    x ^= x << 13;
    x ^= x >> 7;
    x ^= x << 17;
    x
}

fn vec_of(i: i64) -> Vec<f32> {
    let mut x = rng(i, 7);
    (0..DIMS)
        .map(|_| {
            x ^= x << 13;
            x ^= x >> 7;
            x ^= x << 17;
            (x >> 40) as f32 / (1u64 << 24) as f32 - 0.5
        })
        .collect()
}

/// A row's words: two to four of `WORDS`, none for every 5th row.
fn words_of(i: i64) -> Vec<&'static str> {
    if i % 5 == 0 {
        return Vec::new();
    }
    let n = 2 + (rng(i, 3) % 3) as usize;
    (0..n)
        .map(|j| WORDS[(rng(i, 11 + j as u64) % WORDS.len() as u64) as usize])
        .collect()
}

/// The stand-in's score: the query words the row holds (each once).
fn tscore(i: i64, q: &str) -> f64 {
    let w = words_of(i);
    let mut seen: Vec<&str> = Vec::new();
    for t in q.split_whitespace() {
        if w.contains(&t) && !seen.contains(&t) {
            seen.push(t);
        }
    }
    seen.len() as f64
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

fn dist(metric: VecMetric, a: &[f32], b: &[f32]) -> f64 {
    match metric {
        VecMetric::Euclidean => sprig_exec::vector::euclidean(a, b).unwrap(),
        VecMetric::Cosine => sprig_exec::vector::cosine(a, b).unwrap(),
    }
}

#[derive(Debug, Default)]
struct Text {
    searches: Mutex<usize>,
    pages: Mutex<Vec<usize>>,
    composite: bool,
}

/// Row `i`'s primary key: `(id)`, or `(cat, id)` for the composite table.
fn key_of(i: i64, composite: bool) -> Vec<Value> {
    if composite {
        vec![Value::Int(i % 10), Value::Int(i)]
    } else {
        vec![Value::Int(i)]
    }
}

/// Row `i`'s key order.
fn kord(i: i64, composite: bool) -> (i64, i64) {
    if composite { (i % 10, i) } else { (0, i) }
}

fn id_of(pk: &[Value]) -> i64 {
    match pk.last() {
        Some(Value::Int(i)) => *i,
        other => panic!("{other:?}"),
    }
}

impl FullText for Text {
    fn check(&self, _spec: &FtSpec) -> Result<()> {
        Ok(())
    }
    fn score(&self, _spec: &FtSpec, query: &[u8], pk: &[Value]) -> Result<f64> {
        Ok(tscore(id_of(pk), std::str::from_utf8(query).unwrap()))
    }
    /// The first `n` hits, cut inside a run of ties as a host may.
    fn top_hits(
        &self,
        spec: &FtSpec,
        query: &[u8],
        n: usize,
    ) -> Result<Option<(String, Vec<Vec<Value>>)>> {
        self.pages.lock().unwrap().push(n);
        Ok(self.hits(spec, query)?.map(|(i, mut k)| {
            k.truncate(n);
            (i, k)
        }))
    }
    fn hits(&self, _spec: &FtSpec, query: &[u8]) -> Result<Option<(String, Vec<Vec<Value>>)>> {
        *self.searches.lock().unwrap() += 1;
        let q = std::str::from_utf8(query).unwrap();
        let mut all: Vec<(f64, i64)> = (0..N)
            .map(|i| (tscore(i, q), i))
            .filter(|x| x.0 > 0.0)
            .collect();
        // Best first; among ties, NOT key order (the planner must not
        // depend on it).
        all.sort_by(|a, b| b.0.total_cmp(&a.0).then(b.1.cmp(&a.1)));
        Ok(Some((
            "ft".into(),
            all.into_iter()
                .map(|(_, i)| key_of(i, self.composite))
                .collect(),
        )))
    }
}

/// The vector stand-in: exact nearest over every row (or nothing, when
/// `none`), counting each call's `want`.
#[derive(Debug, Default)]
struct Vecs {
    asked: Mutex<Vec<usize>>,
    none: bool,
    composite: bool,
}

impl VectorIndexes for Vecs {
    fn nearest(
        &self,
        spec: &VecSpec,
        q: &[f32],
        want: usize,
        _ef: usize,
    ) -> std::result::Result<Option<VecHits>, SqlError> {
        if self.none || spec.column != "v" {
            return Ok(None);
        }
        self.asked.lock().unwrap().push(want);
        let mut all: Vec<(f64, i64)> = (0..N)
            .map(|i| (dist(spec.metric, q, &vec_of(i)), i))
            .collect();
        all.sort_by(|a, b| a.0.total_cmp(&b.0).then(a.1.cmp(&b.1)));
        Ok(Some(VecHits {
            index: "vi".into(),
            more: want < all.len(),
            keys: all
                .into_iter()
                .take(want)
                .map(|(_, i)| key_of(i, self.composite))
                .collect(),
        }))
    }
}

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

fn table(composite: bool) -> (MemDb, TableDef) {
    let def = TableDef {
        schema: "d".into(),
        name: "t".into(),
        columns: vec![
            ColumnDef::new("id", ColumnType::int(false)).not_null(),
            ColumnDef::new("cat", ColumnType::int(false)),
            ColumnDef::new(
                "body",
                ColumnType::VarChar {
                    chars: 200,
                    collation: Collation::Utf8mb4Bin,
                },
            ),
            ColumnDef::new(
                "v",
                ColumnType::VarBinary {
                    bytes: u32::try_from(DIMS * 4).unwrap(),
                },
            ),
        ],
        primary: Some(IndexDef::new(
            "PRIMARY",
            true,
            if composite {
                vec![IndexPart::asc(1), IndexPart::asc(0)]
            } else {
                vec![IndexPart::asc(0)]
            },
        )),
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
                Value::Str(words_of(i).join(" ").into_bytes().into()),
                Value::Bytes(bytes(&vec_of(i)).into()),
            ],
        )
        .unwrap();
    }
    (db, def)
}

struct Run {
    rows: Vec<(i64, f64)>,
    explain: Vec<String>,
    asked: Vec<usize>,
    /// The text pages asked for.
    pages: Vec<usize>,
}

fn try_run(sql: &str, pending: bool, none: bool) -> std::result::Result<Run, SqlError> {
    try_run_with(sql, pending, none, false)
}

fn try_run_with(
    sql: &str,
    pending: bool,
    none: bool,
    composite: bool,
) -> std::result::Result<Run, SqlError> {
    let (mem, def) = table(composite);
    let (cat, _) = table(composite);
    let store: Arc<dyn Storage> = Arc::new(Store { mem, def, pending });
    let vecs = Arc::new(Vecs {
        asked: Mutex::new(Vec::new()),
        none,
        composite,
    });
    let mut session = Session::new(Persona::MariaDb);
    session.info.vectors = Some(Arc::clone(&vecs) as Arc<dyn VectorIndexes>);
    let text = Arc::new(Text {
        searches: Mutex::new(0),
        pages: Mutex::new(Vec::new()),
        composite,
    });
    session.info.fulltext = Some(Arc::clone(&text) as Arc<dyn FullText>);
    let stmt = Parser::parse_sql(&MySqlDialect {}, sql).unwrap().remove(0);
    let mut plan = Planner::new(&cat, store, &session).plan(&stmt, &[])?;
    let mut ctx = Ctx::new(&session);
    let mut rows = Vec::new();
    while let Some(r) = plan.source.next(&mut ctx)? {
        let id = match r[0] {
            Value::Int(i) => i,
            ref o => panic!("{o:?}"),
        };
        let s = match r.get(1) {
            Some(Value::Double(d)) => *d,
            _ => f64::NAN,
        };
        rows.push((id, s));
    }
    let explain = plan
        .explain
        .iter()
        .map(|r| {
            format!(
                "{}:{}:{}",
                r.access.as_deref().unwrap_or("-"),
                r.key.as_deref().unwrap_or("-"),
                r.rows.map_or_else(|| "-".to_owned(), |n| n.to_string()),
            )
        })
        .collect();
    let asked = vecs.asked.lock().unwrap().clone();
    let pages = text.pages.lock().unwrap().clone();
    Ok(Run {
        rows,
        explain,
        asked,
        pages,
    })
}

fn run(sql: &str) -> Run {
    try_run(sql, false, false).unwrap()
}

#[derive(Clone, Copy)]
struct Opts {
    score: bool,
    wv: f64,
    wt: f64,
    c: usize,
    k: f64,
}

const RRF: Opts = Opts {
    score: false,
    wv: 1.0,
    wt: 1.0,
    c: 100,
    k: 60.0,
};

/// The reference: (id, score), best first, ties by id.
fn reference(
    q: &str,
    qv: &[f32],
    metric: VecMetric,
    keep: impl Fn(i64) -> bool,
    o: Opts,
) -> Vec<(i64, f64)> {
    reference_k(q, qv, metric, keep, o, false)
}

fn reference_k(
    q: &str,
    qv: &[f32],
    metric: VecMetric,
    keep: impl Fn(i64) -> bool,
    o: Opts,
    composite: bool,
) -> Vec<(i64, f64)> {
    let ko = |i: i64| kord(i, composite);
    let mut text: Vec<(f64, i64)> = (0..N)
        .filter(|i| keep(*i))
        .map(|i| (tscore(i, q), i))
        .filter(|x| x.0 > 0.0)
        .collect();
    text.sort_by(|a, b| b.0.total_cmp(&a.0).then(ko(a.1).cmp(&ko(b.1))));
    text.truncate(o.c);
    let mut vecs: Vec<(f64, i64)> = (0..N)
        .filter(|i| keep(*i))
        .map(|i| (dist(metric, qv, &vec_of(i)), i))
        .collect();
    vecs.sort_by(|a, b| a.0.total_cmp(&b.0).then(ko(a.1).cmp(&ko(b.1))));
    vecs.truncate(o.c);
    let mut ids: Vec<i64> = text.iter().chain(&vecs).map(|x| x.1).collect();
    ids.sort_unstable();
    ids.dedup();
    let mut out: Vec<(i64, f64)> = ids
        .into_iter()
        .map(|id| {
            let at_t = text.iter().position(|x| x.1 == id);
            let at_v = vecs.iter().position(|x| x.1 == id);
            let s = if o.score {
                let vs = at_v.map_or(0.0, |p| {
                    let d = vecs[p].0;
                    match metric {
                        VecMetric::Euclidean => 1.0 / (1.0 + d),
                        VecMetric::Cosine => (1.0 - d / 2.0).clamp(0.0, 1.0),
                    }
                });
                let ts = at_t.map_or(0.0, |p| 1.0 / (1.0 + (-text[p].0).exp()));
                (o.wv * vs + o.wt * ts) / (o.wv + o.wt)
            } else {
                at_v.map_or(0.0, |p| o.wv / (o.k + (p + 1) as f64))
                    + at_t.map_or(0.0, |p| o.wt / (o.k + (p + 1) as f64))
            };
            (id, s)
        })
        .collect();
    out.sort_by(|a, b| b.1.total_cmp(&a.1).then(ko(a.0).cmp(&ko(b.0))));
    out
}

fn qv() -> (Vec<f32>, String) {
    let q = vec_of(77_777);
    (q.clone(), format!("X'{}'", hex(&bytes(&q))))
}

fn same(got: &[(i64, f64)], want: &[(i64, f64)], what: &str) {
    assert_eq!(
        got.iter().map(|x| x.0).collect::<Vec<_>>(),
        want.iter().map(|x| x.0).collect::<Vec<_>>(),
        "{what}"
    );
    for (g, w) in got.iter().zip(want) {
        assert!((g.1 - w.1).abs() < 1e-12, "{what}: {g:?} vs {w:?}");
    }
}

const Q: &str = "red trail shoe";

#[test]
fn rrf_matches_the_reference() {
    let (q, lit) = qv();
    for (f, metric) in [
        ("VEC_DISTANCE_EUCLIDEAN", VecMetric::Euclidean),
        ("VEC_DISTANCE_COSINE", VecMetric::Cosine),
    ] {
        let r = run(&format!(
            "SELECT id, SPRIG_HYBRID(MATCH(body) AGAINST ('{Q}'), {f}(v, {lit})) AS s FROM t \
             ORDER BY s DESC LIMIT 10"
        ));
        let want = reference(Q, &q, metric, |_| true, RRF);
        same(&r.rows, &want[..10], f);
        assert_eq!(r.asked, vec![100], "{f}");
        // The text list's page grew past the ties at its edge (scores are
        // whole numbers here, so ties run long).
        assert!(
            r.pages.len() >= 2 && r.pages[0] == 100,
            "{f}: {:?}",
            r.pages
        );
        // Only the first LIMIT fused rows are read.
        assert_eq!(r.explain[0], "range:PRIMARY:10", "{:?}", r.explain);
    }
    // The call itself in ORDER BY, OFFSET counted, and a larger LIMIT
    // raises the candidates.
    let r = run(&format!(
        "SELECT id FROM t ORDER BY SPRIG_HYBRID(MATCH(body) AGAINST ('{Q}'), \
         VEC_DISTANCE_EUCLIDEAN(v, {lit})) DESC LIMIT 5 OFFSET 145"
    ));
    let want = reference(
        Q,
        &q,
        VecMetric::Euclidean,
        |_| true,
        Opts { c: 150, ..RRF },
    );
    assert_eq!(
        r.rows.iter().map(|x| x.0).collect::<Vec<_>>(),
        want[145..150].iter().map(|x| x.0).collect::<Vec<_>>()
    );
    assert_eq!(r.asked, vec![150]);
}

#[test]
fn options_change_the_fusion() {
    let (q, lit) = qv();
    for (json, o) in [
        (r#"{"fusion":"score"}"#, Opts { score: true, ..RRF }),
        (
            r#"{"fusion":"score","vector_weight":3,"text_weight":0.5}"#,
            Opts {
                score: true,
                wv: 3.0,
                wt: 0.5,
                ..RRF
            },
        ),
        (
            r#"{"text_weight":2,"candidates":20,"rrf_k":1}"#,
            Opts {
                wt: 2.0,
                c: 20,
                k: 1.0,
                ..RRF
            },
        ),
        (r#"{"vector_weight":0}"#, Opts { wv: 0.0, ..RRF }),
    ] {
        let r = run(&format!(
            "SELECT id, SPRIG_HYBRID(MATCH(body) AGAINST ('{Q}'), VEC_DISTANCE_COSINE(v, {lit}), \
             '{json}') AS s FROM t ORDER BY s DESC LIMIT 12"
        ));
        let want = reference(Q, &q, VecMetric::Cosine, |_| true, o);
        same(&r.rows, &want[..12], json);
    }
}

#[test]
fn conditions_shape_both_lists() {
    let (q, lit) = qv();
    // A selective condition: both lists rank only the rows it keeps, so the
    // vector list grows until 100 pass.
    let r = run(&format!(
        "SELECT id, SPRIG_HYBRID(MATCH(body) AGAINST ('{Q}'), VEC_DISTANCE_EUCLIDEAN(v, {lit})) \
         AS s FROM t WHERE cat = 3 ORDER BY s DESC LIMIT 10"
    ));
    let want = reference(Q, &q, VecMetric::Euclidean, |i| i % 10 == 3, RRF);
    same(&r.rows, &want[..10], "cat = 3");
    assert!(r.rows.iter().all(|x| x.0 % 10 == 3));
    // 100 asked, about 10 passed: the next round asks what that rate
    // needs (at least x4), and reads only the new rows.
    assert!(
        r.asked.len() == 2 && r.asked[0] == 100 && r.asked[1] >= 1000,
        "{:?}",
        r.asked
    );
    // A condition few rows pass: every one of them, nothing else.
    let r = run(&format!(
        "SELECT id, SPRIG_HYBRID(MATCH(body) AGAINST ('{Q}'), VEC_DISTANCE_EUCLIDEAN(v, {lit})) \
         AS s FROM t WHERE id < 7 ORDER BY s DESC LIMIT 10"
    ));
    let want = reference(Q, &q, VecMetric::Euclidean, |i| i < 7, RRF);
    same(&r.rows, &want, "id < 7");
    assert_eq!(r.rows.len(), 7);
    // A condition no row passes: no rows.
    let r = run(&format!(
        "SELECT id FROM t WHERE cat = 77 ORDER BY SPRIG_HYBRID(MATCH(body) AGAINST ('{Q}'), \
         VEC_DISTANCE_EUCLIDEAN(v, {lit})) DESC LIMIT 10"
    ));
    assert!(r.rows.is_empty());
    // A query no row holds a word of: the vector list alone.
    let r = run(&format!(
        "SELECT id, SPRIG_HYBRID(MATCH(body) AGAINST ('zebra'), VEC_DISTANCE_EUCLIDEAN(v, {lit})) \
         AS s FROM t ORDER BY s DESC LIMIT 10"
    ));
    let want = reference("zebra", &q, VecMetric::Euclidean, |_| true, RRF);
    same(&r.rows, &want[..10], "no text hits");
}

#[test]
fn exact_lists_match_too() {
    let (q, lit) = qv();
    let sql = |opt: &str| {
        format!(
            "SELECT id, SPRIG_HYBRID(MATCH(body) AGAINST ('{Q}'), VEC_DISTANCE_EUCLIDEAN(v, \
             {lit}){opt}) AS s FROM t WHERE cat <> 4 ORDER BY s DESC LIMIT 10"
        )
    };
    let want = reference(Q, &q, VecMetric::Euclidean, |i| i % 10 != 4, RRF);
    // The transaction holds writes of its own: every row is read.
    let r = try_run(&sql(""), true, false).unwrap();
    same(&r.rows, &want[..10], "pending writes");
    assert!(r.asked.is_empty());
    // No vector index answers.
    let r = try_run(&sql(""), false, true).unwrap();
    same(&r.rows, &want[..10], "no index");
    // Asked for.
    let r = run(&sql(", '{\"exact\": true}'"));
    same(&r.rows, &want[..10], "exact option");
    assert!(r.asked.is_empty());
}

#[test]
fn other_shapes_are_refused() {
    let (_, lit) = qv();
    let h = format!("SPRIG_HYBRID(MATCH(body) AGAINST ('{Q}'), VEC_DISTANCE_EUCLIDEAN(v, {lit}))");
    for sql in [
        format!("SELECT id FROM t ORDER BY {h} LIMIT 5"),
        format!("SELECT id FROM t ORDER BY {h} DESC"),
        format!("SELECT id, {h} FROM t LIMIT 5"),
        format!("SELECT id FROM t WHERE {h} > 0 ORDER BY {h} DESC LIMIT 5"),
        format!("SELECT id FROM t WHERE RAND() < 2 ORDER BY {h} DESC LIMIT 5"),
        format!("SELECT cat, MAX({h}) FROM t GROUP BY cat ORDER BY 2 DESC LIMIT 5"),
        format!(
            "SELECT t.id FROM t JOIN t AS u ON u.id = t.id ORDER BY SPRIG_HYBRID(MATCH(t.body) \
             AGAINST ('{Q}'), VEC_DISTANCE_EUCLIDEAN(t.v, {lit})) DESC LIMIT 5"
        ),
        format!(
            "SELECT id FROM t ORDER BY SPRIG_HYBRID(1, VEC_DISTANCE_EUCLIDEAN(v, {lit})) DESC \
             LIMIT 5"
        ),
        format!(
            "SELECT id FROM t ORDER BY SPRIG_HYBRID(MATCH(body) AGAINST ('{Q}'), id) DESC LIMIT 5"
        ),
        format!(
            "SELECT id FROM t ORDER BY SPRIG_HYBRID(MATCH(body) AGAINST ('{Q}'), \
             VEC_DISTANCE_EUCLIDEAN(v, v)) DESC LIMIT 5"
        ),
    ] {
        let e = try_run(&sql, false, false)
            .err()
            .unwrap_or_else(|| panic!("{sql}"));
        assert_eq!(e.code, 1235, "{sql}: {e:?}");
    }
    for (sql, code) in [
        (
            format!("SELECT id FROM t ORDER BY {h} DESC LIMIT 10001"),
            39738,
        ),
        (
            format!(
                "SELECT id FROM t ORDER BY SPRIG_HYBRID(MATCH(body) AGAINST ('{Q}'), \
                 VEC_DISTANCE_EUCLIDEAN(v, {lit}), '{{\"candidates\": 0}}') DESC LIMIT 5"
            ),
            39738,
        ),
        (
            format!(
                "SELECT id FROM t ORDER BY SPRIG_HYBRID(MATCH(body) AGAINST ('{Q}'), \
                 VEC_DISTANCE_EUCLIDEAN(v, {lit}), '{{\"fusion\": \"max\"}}') DESC LIMIT 5"
            ),
            1210,
        ),
    ] {
        let e = try_run(&sql, false, false)
            .err()
            .unwrap_or_else(|| panic!("{sql}"));
        assert_eq!(e.code, code, "{sql}: {e:?}");
    }
}

#[test]
fn a_composite_key_orders_ties_and_reads_its_rows() {
    let (q, lit) = qv();
    for (opt, o) in [
        ("", RRF),
        (", '{\"fusion\": \"score\"}'", Opts { score: true, ..RRF }),
    ] {
        let r = try_run_with(
            &format!(
                "SELECT id, SPRIG_HYBRID(MATCH(body) AGAINST ('{Q}'), VEC_DISTANCE_EUCLIDEAN(v, \
                 {lit}){opt}) AS s FROM t WHERE cat < 6 ORDER BY s DESC LIMIT 25"
            ),
            false,
            false,
            true,
        )
        .unwrap();
        let want = reference_k(Q, &q, VecMetric::Euclidean, |i| i % 10 < 6, o, true);
        same(&r.rows, &want[..25], opt);
    }
}
