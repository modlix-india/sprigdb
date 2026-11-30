//! `WHERE MATCH ... ORDER BY MATCH ... DESC LIMIT n`: the full-text path
//! reads the rows the search finds best first, so the page is read off the
//! search's order and the read stops after it, with the same rows (equal
//! scores in the search's order) as reading and sorting every hit. When
//! the `MATCH` is the only condition, the host is asked for the page's
//! rows only (`FullText::top_hits`).

#![allow(
    clippy::unwrap_used,
    clippy::cast_possible_truncation,
    clippy::cast_possible_wrap,
    clippy::cast_precision_loss,
    clippy::cast_sign_loss,
    clippy::uninlined_format_args
)]

mod common;

use std::collections::HashMap;
use std::sync::Arc;

use common::world::int;
use common::{Outcome, Spec, col_nn, load_mem, run_ours, run_ours_params, session, text_col};
use sprig_engine::keys::collation::Collation;
use sprig_engine::row::{ColumnType, Value};
use sprig_exec::{FtSpec, FullText, Persona, Result, Session};
use sprig_plan::PlanOptions;

const ROWS: i64 = 3000;

/// A search that finds every row whose id isn't a multiple of 7, scored
/// by `(id * 37) % 101` (many equal scores), best first and equal scores by
/// id, as a host's search answers.
#[derive(Debug)]
struct Stub {
    hits: Vec<(i64, f64)>,
    score: HashMap<i64, f64>,
}

impl Stub {
    fn new() -> Self {
        let mut hits: Vec<(i64, f64)> = (0..ROWS)
            .filter(|i| i % 7 != 0)
            .map(|i| (i, ((i * 37) % 101) as f64 / 8.0))
            .collect();
        hits.sort_by(|a, b| b.1.total_cmp(&a.1).then(a.0.cmp(&b.0)));
        let score = hits.iter().copied().collect();
        Self { hits, score }
    }
}

impl FullText for Stub {
    fn check(&self, _spec: &FtSpec) -> Result<()> {
        Ok(())
    }
    fn score(&self, _spec: &FtSpec, _query: &[u8], pk: &[Value]) -> Result<f64> {
        let Some(Value::Int(id)) = pk.first() else {
            return Ok(0.0);
        };
        Ok(self.score.get(id).copied().unwrap_or(0.0))
    }
    fn hits(&self, _spec: &FtSpec, _query: &[u8]) -> Result<Option<(String, Vec<Vec<Value>>)>> {
        Ok(Some((
            "fb".into(),
            self.hits.iter().map(|(id, _)| vec![int(*id)]).collect(),
        )))
    }
    // Only the page: a plan that needed more rows would come out short.
    fn top_hits(
        &self,
        _spec: &FtSpec,
        _query: &[u8],
        n: usize,
    ) -> Result<Option<(String, Vec<Vec<Value>>)>> {
        Ok(Some((
            "fb".into(),
            self.hits
                .iter()
                .take(n)
                .map(|(id, _)| vec![int(*id)])
                .collect(),
        )))
    }
}

fn db() -> Arc<sprig_plan::mem::MemDb> {
    let rows = (0..ROWS)
        .map(|i| vec![int(i), int(i % 10), Value::str(&format!("body {i}"))])
        .collect();
    load_mem(
        "d",
        &[Spec {
            name: "d",
            cols: vec![
                col_nn("id", "INT", ColumnType::int(false)),
                col_nn("g", "INT", ColumnType::int(false)),
                text_col("body", 40, Collation::Utf8mb4Uca1400AiCi),
            ],
            pk: vec![("id", None, false)],
            keys: vec![],
            rows,
        }],
    )
}

fn sess() -> Session {
    let mut s = session(Persona::MariaDb);
    s.info.fulltext = Some(Arc::new(Stub::new()));
    s
}

fn rows(o: &Outcome, sql: &str) -> Vec<Vec<u8>> {
    match o {
        Outcome::Rows(r) => r.clone(),
        Outcome::Error(c, m) => panic!("{sql}: {c} {m}"),
    }
}

#[test]
fn a_page_by_score_reads_only_the_page() {
    let db = db();
    let s = sess();
    let m = "MATCH(body) AGAINST('x')";
    // `order_by_index` off: every hit read and sorted (the plan before).
    let sorted = PlanOptions {
        order_by_index: false,
        ..PlanOptions::for_persona(Persona::MariaDb)
    };
    for (sql, limit) in [
        (
            format!("SELECT id, {m} FROM d WHERE {m} ORDER BY {m} DESC LIMIT 20"),
            20,
        ),
        (
            format!("SELECT id, {m} AS s FROM d WHERE {m} ORDER BY s DESC LIMIT 5"),
            5,
        ),
        (
            format!("SELECT id FROM d WHERE {m} ORDER BY {m} DESC LIMIT 100, 30"),
            130,
        ),
        (
            format!("SELECT id, g FROM d WHERE {m} AND g = 3 ORDER BY {m} DESC LIMIT 25"),
            0,
        ),
        (
            format!("SELECT id FROM d WHERE {m} ORDER BY {m} DESC LIMIT 1"),
            1,
        ),
    ] {
        let ours = run_ours(&db, &s, &sql, None);
        let before = run_ours(&db, &s, &sql, Some(sorted.clone()));
        assert_eq!(
            rows(&ours.outcome, &sql),
            rows(&before.outcome, &sql),
            "{sql}"
        );
        let step = &ours.explain[0];
        assert_eq!(step.access.as_deref(), Some("fulltext"), "{sql}");
        // As the servers' EXPLAIN shows it.
        assert!(
            step.extra.iter().any(|e| e == "Using filesort"),
            "{sql}: {:?}",
            step.extra
        );
        assert!(
            before.rows_examined > 2000,
            "{sql}: before {}",
            before.rows_examined
        );
        if limit > 0 {
            assert_eq!(ours.rows_examined, limit, "{sql}");
        } else {
            // A filter the search doesn't know: about ten rows read per row
            // kept, still far fewer than every hit.
            assert!(ours.rows_examined < 400, "{sql}: {}", ours.rows_examined);
        }
    }
}

#[test]
fn other_orders_still_sort() {
    let db = db();
    let s = sess();
    let m = "MATCH(body) AGAINST('x')";
    for sql in [
        format!("SELECT id FROM d WHERE {m} ORDER BY {m} LIMIT 10"),
        format!("SELECT id FROM d WHERE {m} ORDER BY {m} DESC, id DESC LIMIT 10"),
        format!("SELECT id FROM d WHERE {m} ORDER BY {m} DESC"),
        format!("SELECT id FROM d WHERE {m} ORDER BY MATCH(body) AGAINST('y') DESC LIMIT 10"),
    ] {
        let ours = run_ours(&db, &s, &sql, None);
        let before = run_ours(
            &db,
            &s,
            &sql,
            Some(PlanOptions {
                order_by_index: false,
                ..PlanOptions::for_persona(Persona::MariaDb)
            }),
        );
        assert_eq!(
            rows(&ours.outcome, &sql),
            rows(&before.outcome, &sql),
            "{sql}"
        );
        assert!(ours.rows_examined > 2000, "{sql}: {}", ours.rows_examined);
    }
}

/// `AGAINST (?)`: the value bound for it is the search text, in each mode,
/// and a `?` after it takes the next value (lead-ft, SE779; before, the
/// planner left `MATCH`'s `?` unnumbered: 39960 "a named parameter").
#[test]
fn against_takes_a_bound_value() {
    let db = db();
    let s = sess();
    for mode in ["", " IN BOOLEAN MODE", " WITH QUERY EXPANSION"] {
        let lit = format!(
            "SELECT id, MATCH(body) AGAINST('x'{mode}) FROM d WHERE MATCH(body) AGAINST('x'{mode}) AND g = 3 ORDER BY id LIMIT 7"
        );
        let prep = format!(
            "SELECT id, MATCH(body) AGAINST(?{mode}) FROM d WHERE MATCH(body) AGAINST(?{mode}) AND g = ? ORDER BY id LIMIT 7"
        );
        let want = run_ours(&db, &s, &lit, None);
        let got = run_ours_params(
            &db,
            &s,
            &prep,
            None,
            &[Value::str("x"), Value::str("x"), int(3)],
        );
        assert_eq!(
            rows(&got.outcome, &prep),
            rows(&want.outcome, &lit),
            "{prep}"
        );
        assert_eq!(rows(&want.outcome, &lit).len(), 7, "{lit}");
    }
    // Too few values: the servers' 1210.
    let short = run_ours_params(
        &db,
        &s,
        "SELECT id FROM d WHERE MATCH(body) AGAINST(?) AND g = ?",
        None,
        &[Value::str("x")],
    );
    assert!(
        matches!(short.outcome, Outcome::Error(1210, _)),
        "{:?}",
        short.outcome
    );
    // `X'..'`: the text of those bytes (bound values written in as hex).
    let hex = run_ours(
        &db,
        &s,
        "SELECT COUNT(*) FROM d WHERE MATCH(body) AGAINST(X'78')",
        None,
    );
    let lit = run_ours(
        &db,
        &s,
        "SELECT COUNT(*) FROM d WHERE MATCH(body) AGAINST('x')",
        None,
    );
    assert_eq!(rows(&hex.outcome, "hex"), rows(&lit.outcome, "lit"));
}
