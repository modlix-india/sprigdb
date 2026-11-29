//! Keyset pagination over a key of several columns: `WHERE (k > a) OR
//! (k = a AND c > b) ORDER BY k, c LIMIT n` and the row form `(k, c) >
//! (a, b)` read a range of the matching key from the page's start and stop
//! after the page, in both directions and with mixed directions where the
//! key's own order gives them. Every answer is compared with the same
//! query planned without any range (a full read, sorted), and, when
//! `SPRIG_PLAN_ORACLE_MARIADB` names a MariaDB client command, with
//! MariaDB's own answer.

#![allow(
    clippy::unwrap_used,
    clippy::too_many_lines,
    clippy::cast_possible_wrap,
    clippy::cast_possible_truncation,
    clippy::format_push_string,
    clippy::uninlined_format_args,
    clippy::cast_sign_loss,
    clippy::doc_markdown,
    clippy::many_single_char_names,
    clippy::similar_names
)]

mod common;

use std::sync::Arc;

use common::world::int;
use common::{
    Oracle, Outcome, Spec, col, col_nn, load_mem, run_ours, same, session, show, text_col,
};
use sprig_engine::keys::collation::Collation;
use sprig_engine::row::{ColumnType, Value};
use sprig_exec::Persona;
use sprig_plan::mem::MemDb;

const K: i64 = 40;
const C: i64 = 25;

/// `t(k, c, g, h, v)`: primary key `(k, c)`, key `kd (k, c DESC)`, key
/// `gh (g, h)` over nullable columns; `s(name, n, v)`: primary key
/// `(name, n)` with a case-insensitive collation.
fn specs() -> Vec<Spec> {
    let mut rows = Vec::new();
    for k in 0..K {
        for c in 0..C {
            let g = if (k + c) % 11 == 0 {
                Value::Null
            } else {
                int((k * 7 + c) % 13)
            };
            let h = if c % 7 == 0 { Value::Null } else { int(c % 5) };
            rows.push(vec![int(k), int(c), g, h, Value::str(&format!("v{k}-{c}"))]);
        }
    }
    let t = Spec {
        name: "t",
        cols: vec![
            col_nn("k", "INT", ColumnType::int(false)),
            col_nn("c", "INT", ColumnType::int(false)),
            col("g", "INT", ColumnType::int(false)),
            col("h", "INT", ColumnType::int(false)),
            text_col("v", 20, Collation::Utf8mb4Uca1400AiCi),
        ],
        pk: vec![("k", None, false), ("c", None, false)],
        keys: vec![
            ("kd", false, vec![("k", None, false), ("c", None, true)]),
            ("gh", false, vec![("g", None, false), ("h", None, false)]),
        ],
        rows,
    };
    let names = ["ann", "Bob", "bob", "carl", "Dee", "eve", "FAY", "gus"];
    let mut srows = Vec::new();
    for (i, name) in names.iter().enumerate() {
        for n in 0..30i64 {
            srows.push(vec![
                Value::str(&format!("{name}{}", i % 3)),
                int(n),
                Value::str(&format!("{name}:{n}")),
            ]);
        }
    }
    let s = Spec {
        name: "s",
        cols: vec![
            {
                let mut c = text_col("name", 12, Collation::Utf8mb4GeneralCi);
                c.sql.push_str(" NOT NULL");
                c.nullable = false;
                c
            },
            col_nn("n", "INT", ColumnType::int(false)),
            text_col("v", 20, Collation::Utf8mb4Uca1400AiCi),
        ],
        pk: vec![("name", None, false), ("n", None, false)],
        keys: vec![],
        rows: srows,
    };
    vec![t, s]
}

fn db() -> Arc<MemDb> {
    load_mem("d", &specs())
}

/// One keyset page: the query, the key it should read as a range, its
/// `LIMIT`.
struct Case {
    sql: String,
    key: &'static str,
    limit: u64,
    /// The `WHERE` condition, for the reference query.
    cond: String,
    rest: String,
    cols: &'static str,
    table: &'static str,
}

fn case(
    cols: &'static str,
    table: &'static str,
    cond: String,
    order: &str,
    limit: u64,
    key: &'static str,
) -> Case {
    let rest = format!("ORDER BY {order} LIMIT {limit}");
    Case {
        sql: format!("SELECT {cols} FROM {table} WHERE {cond} {rest}"),
        key,
        limit,
        cond,
        rest,
        cols,
        table,
    }
}

fn cases() -> Vec<Case> {
    let mut out = Vec::new();
    let points = [
        (0, 0),
        (0, 24),
        (3, 7),
        (17, 0),
        (17, 12),
        (39, 23),
        (39, 24),
        (-1, 5),
        (40, 0),
    ];
    for &(a, b) in &points {
        for limit in [1u64, 10, 60] {
            // Forward pages on the primary key, both spellings.
            out.push(case(
                "k, c, v",
                "t",
                format!("(k > {a}) OR (k = {a} AND c > {b})"),
                "k, c",
                limit,
                "PRIMARY",
            ));
            out.push(case(
                "k, c, v",
                "t",
                format!("(k, c) > ({a}, {b})"),
                "k, c",
                limit,
                "PRIMARY",
            ));
            out.push(case(
                "k, c",
                "t",
                format!("(k, c) >= ({a}, {b})"),
                "k, c",
                limit,
                "PRIMARY",
            ));
            out.push(case(
                "k, c, v",
                "t",
                format!("k > {a} OR k = {a} AND c >= {b}"),
                "k, c",
                limit,
                "PRIMARY",
            ));
            // Backward pages: the key read from its end.
            out.push(case(
                "k, c, v",
                "t",
                format!("(k < {a}) OR (k = {a} AND c < {b})"),
                "k DESC, c DESC",
                limit,
                "PRIMARY",
            ));
            out.push(case(
                "k, c",
                "t",
                format!("(k, c) <= ({a}, {b})"),
                "k DESC, c DESC",
                limit,
                "PRIMARY",
            ));
            // Mixed directions: only `kd (k, c DESC)` holds them.
            out.push(case(
                "k, c, v",
                "t",
                format!("(k > {a}) OR (k = {a} AND c < {b})"),
                "k, c DESC",
                limit,
                "kd",
            ));
            out.push(case(
                "k, c, v",
                "t",
                format!("(k < {a}) OR (k = {a} AND c > {b})"),
                "k DESC, c",
                limit,
                "kd",
            ));
            // Nullable columns of a secondary key, the primary key after.
            out.push(case(
                "g, h, k, c",
                "t",
                format!("(g, h) > ({}, {})", a % 13, b % 5),
                "g, h, k, c",
                limit,
                "gh",
            ));
            out.push(case(
                "g, h, k, c",
                "t",
                format!(
                    "g > {g} OR (g = {g} AND h > {h}) OR (g = {g} AND h = {h} AND k > {a}) OR (g = {g} AND h = {h} AND k = {a} AND c > {b})",
                    g = a % 13,
                    h = b % 5
                ),
                "g, h, k, c",
                limit,
                "gh",
            ));
        }
    }
    // Strings under a case-insensitive collation: equal names in another
    // case are one value of the key.
    for (name, n) in [
        ("bob1", 3),
        ("BOB2", 29),
        ("a", 0),
        ("carl0", 30),
        ("zz", 0),
        ("Dee1", 10),
    ] {
        for limit in [1u64, 25, 70] {
            out.push(case(
                "name, n, v",
                "s",
                format!("(name, n) > ('{name}', {n})"),
                "name, n",
                limit,
                "PRIMARY",
            ));
            out.push(case(
                "name, n",
                "s",
                format!("name > '{name}' OR (name = '{name}' AND n > {n})"),
                "name, n",
                limit,
                "PRIMARY",
            ));
            out.push(case(
                "name, n",
                "s",
                format!("(name, n) < ('{name}', {n})"),
                "name DESC, n DESC",
                limit,
                "PRIMARY",
            ));
        }
    }
    out
}

fn rows_of(o: &Outcome, sql: &str) -> Vec<Vec<u8>> {
    match o {
        Outcome::Rows(r) => r.clone(),
        Outcome::Error(code, msg) => panic!("{sql}: error {code}: {msg}"),
    }
}

#[test]
fn keyset_pages_read_a_range_and_stop_after_the_page() {
    let db = db();
    let s = session(Persona::MariaDb);
    let all = cases();
    // `SPRIG_PLAN_KEYSET_REPORT`: print each page's plan and rows examined
    // instead of checking them (the results are still checked).
    let report = std::env::var_os("SPRIG_PLAN_KEYSET_REPORT").is_some();
    let (mut total, mut pages) = (0u64, 0u64);
    for c in &all {
        let ours = run_ours(&db, &s, &c.sql, None);
        let got = rows_of(&ours.outcome, &c.sql);
        // The same query with a condition no range analysis reads.
        let reference = format!(
            "SELECT {} FROM {} WHERE IF(({}), 1, 0) = 1 {}",
            c.cols, c.table, c.cond, c.rest
        );
        let want = rows_of(&run_ours(&db, &s, &reference, None).outcome, &reference);
        assert_eq!(got, want, "{}", c.sql);
        let step = &ours.explain[0];
        let sig = format!(
            "{}:{}",
            step.access.as_deref().unwrap_or("-"),
            step.key.as_deref().unwrap_or("-")
        );
        total += ours.rows_examined;
        pages += c.limit;
        if report {
            println!(
                "REPORT {sig} examined={} limit={} {}",
                ours.rows_examined, c.limit, c.sql
            );
            continue;
        }
        // A full page (the LIMIT cuts the range) is read in order and stops
        // early. A range smaller than the LIMIT is read whole either way,
        // and the planner may read another key and sort those few rows.
        if got.len() as u64 == c.limit && c.limit >= 2 {
            assert_eq!(sig, format!("range:{}", c.key), "{}", c.sql);
            assert!(
                !step.extra.iter().any(|e| e.contains("filesort")),
                "{}: {:?}",
                c.sql,
                step.extra
            );
        }
        // The page and nothing before it: at most one extra entry read at
        // a range's edge.
        assert!(
            ours.rows_examined <= c.limit + 1,
            "{}: {} rows examined for a page of {}",
            c.sql,
            ours.rows_examined,
            c.limit
        );
    }
    println!(
        "REPORT {} pages: {total} rows examined for {pages} rows of LIMIT",
        all.len()
    );
}

#[test]
fn a_full_walk_of_pages_returns_every_row_once() {
    let db = db();
    let s = session(Persona::MariaDb);
    for (cond, order, desc) in [
        ("(k, c) > ({a}, {b})", "k, c", false),
        ("k > {a} OR (k = {a} AND c > {b})", "k, c", false),
        ("(k, c) < ({a}, {b})", "k DESC, c DESC", true),
        ("k > {a} OR (k = {a} AND c < {b})", "k, c DESC", false),
    ] {
        let mut seen: Vec<(i64, i64)> = Vec::new();
        let mut after: Option<(i64, i64)> = None;
        let mut examined = 0;
        loop {
            let wh = after.map_or_else(String::new, |(a, b)| {
                format!(
                    "WHERE {}",
                    cond.replace("{a}", &a.to_string())
                        .replace("{b}", &b.to_string())
                )
            });
            let sql = format!("SELECT k, c FROM t {wh} ORDER BY {order} LIMIT 37");
            let out = run_ours(&db, &s, &sql, None);
            examined += out.rows_examined;
            let page: Vec<(i64, i64)> = rows_of(&out.outcome, &sql)
                .iter()
                .map(|r| {
                    let t = String::from_utf8_lossy(r);
                    let (a, b) = t.split_once('\t').unwrap();
                    (a.parse().unwrap(), b.parse().unwrap())
                })
                .collect();
            let len = page.len();
            after = page.last().copied();
            seen.extend(page);
            if len < 37 {
                break;
            }
        }
        let mut want: Vec<(i64, i64)> = (0..K).flat_map(|k| (0..C).map(move |c| (k, c))).collect();
        match (order, desc) {
            (_, true) => want.reverse(),
            ("k, c DESC", _) => want.sort_by(|x, y| x.0.cmp(&y.0).then(y.1.cmp(&x.1))),
            _ => {}
        }
        assert_eq!(seen, want, "{cond}");
        // Each row read once, plus at most one entry per page.
        let pages = (K * C) as u64 / 37 + 1;
        assert!(
            examined <= (K * C) as u64 + pages,
            "{cond}: {examined} rows examined"
        );
    }
}

#[test]
fn row_comparisons_with_nulls_and_shapes_match_their_meaning() {
    let db = db();
    let s = session(Persona::MariaDb);
    for (sql, want) in [
        // A NULL in the first place: no row; in the second: the rows the
        // first column settles.
        ("SELECT COUNT(*) FROM t WHERE (k, c) > (NULL, 3)", "0"),
        ("SELECT COUNT(*) FROM t WHERE (k, c) > (38, NULL)", "25"),
        ("SELECT COUNT(*) FROM t WHERE (k, c) >= (39, 24)", "1"),
        ("SELECT COUNT(*) FROM t WHERE (k, c) < (0, 0)", "0"),
        ("SELECT COUNT(*) FROM t WHERE (g, h) > (12, 4)", "0"),
        ("SELECT COUNT(*) FROM t WHERE (k, c, g) > (39, 23, 0)", "2"),
    ] {
        let out = run_ours(&db, &s, sql, None);
        let got = rows_of(&out.outcome, sql);
        assert_eq!(got, vec![want.as_bytes().to_vec()], "{sql}");
    }
}

/// With `SPRIG_PLAN_ORACLE_MARIADB` set: every page against MariaDB.
#[test]
fn keyset_pages_match_mariadb() {
    let oracles: Vec<Oracle> = Oracle::from_env()
        .into_iter()
        .filter(|o| o.persona == Persona::MariaDb)
        .collect();
    let Some(oracle) = oracles.first() else {
        return;
    };
    let dbname = "rp_keyset";
    oracle.load(dbname, &specs());
    let db = db();
    let s = session(Persona::MariaDb);
    let all = cases();
    let sqls: Vec<String> = all.iter().map(|c| c.sql.clone()).collect();
    let answers = oracle.answers(dbname, &sqls);
    let mut bad = String::new();
    for (c, theirs) in all.iter().zip(&answers) {
        let ours = run_ours(&db, &s, &c.sql, None).outcome;
        if !same(&ours, theirs, true) {
            bad.push_str(&format!(
                "\n{}\n  ours: {}\n  mariadb: {}",
                c.sql,
                show(&ours),
                show(theirs)
            ));
        }
    }
    oracle.drop_db(dbname);
    assert!(bad.is_empty(), "differences from MariaDB:{bad}");
}
