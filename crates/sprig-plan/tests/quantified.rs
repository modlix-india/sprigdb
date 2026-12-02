//! `a op ANY | SOME | ALL (subquery)`: the answers mysql:8.4.13 and
//! mariadb:11.8.10 gave for the same tables (SE1179), on both personas.

#![allow(clippy::unwrap_used, clippy::too_many_lines)]

mod common;

use common::world::int;
use common::{Outcome, Spec, col, col_nn, load_mem, run_ours, session};
use sprig_engine::row::{ColumnType, Value};
use sprig_exec::Persona;

const DB: &str = "q";

fn table(name: &'static str, val: &'static str, rows: &[(i64, Option<i64>)]) -> Spec {
    Spec {
        name,
        cols: vec![
            col_nn("id", "INT", ColumnType::int(false)),
            col(val, "INT", ColumnType::int(false)),
        ],
        pk: vec![("id", None, false)],
        keys: Vec::new(),
        rows: rows
            .iter()
            .map(|&(id, v)| vec![int(id), v.map_or(Value::Null, int)])
            .collect(),
    }
}

fn rows(o: &Outcome) -> Vec<String> {
    match o {
        Outcome::Rows(r) => r
            .iter()
            .map(|l| String::from_utf8_lossy(l).into_owned())
            .collect(),
        Outcome::Error(code, msg) => vec![format!("ERROR {code}: {msg}")],
    }
}

#[test]
fn any_and_all_of_a_subquery_answer_as_both_servers() {
    let db = load_mem(
        DB,
        &[
            table(
                "a",
                "v",
                &[(1, Some(1)), (2, Some(2)), (3, Some(3)), (4, None)],
            ),
            table("b", "w", &[(1, Some(2)), (2, Some(3))]),
            table("e", "w", &[]),
            table("n", "w", &[(1, Some(2)), (2, None)]),
        ],
    );
    let cases: &[(&str, &[&str])] = &[
        (
            "SELECT id, v > ANY (SELECT w FROM b), v > ALL (SELECT w FROM b), \
             v < SOME (SELECT w FROM b), v <= ALL (SELECT w FROM b), \
             v >= ANY (SELECT w FROM b) FROM a ORDER BY id",
            &[
                "1\t0\t0\t1\t1\t0",
                "2\t0\t0\t1\t1\t1",
                "3\t1\t0\t0\t0\t1",
                "4\tNULL\tNULL\tNULL\tNULL\tNULL",
            ],
        ),
        (
            "SELECT id, v = ANY (SELECT w FROM b), v = ALL (SELECT w FROM b), \
             v <> ANY (SELECT w FROM b), v <> ALL (SELECT w FROM b) FROM a ORDER BY id",
            &[
                "1\t0\t0\t1\t1",
                "2\t1\t0\t1\t0",
                "3\t1\t0\t1\t0",
                "4\tNULL\tNULL\tNULL\tNULL",
            ],
        ),
        (
            "SELECT id, v < ALL (SELECT w FROM e), v < ANY (SELECT w FROM e), \
             v = ALL (SELECT w FROM e), v <> ANY (SELECT w FROM e) FROM a ORDER BY id",
            &[
                "1\t1\t0\t1\t0",
                "2\t1\t0\t1\t0",
                "3\t1\t0\t1\t0",
                "4\t1\t0\t1\t0",
            ],
        ),
        (
            "SELECT id, v >= ALL (SELECT w FROM n), v > ANY (SELECT w FROM n), \
             v <> ANY (SELECT w FROM n), v <> ALL (SELECT w FROM n), \
             v = ALL (SELECT w FROM n) FROM a ORDER BY id",
            &[
                "1\t0\tNULL\t1\tNULL\t0",
                "2\tNULL\tNULL\tNULL\t0\tNULL",
                "3\tNULL\t1\t1\tNULL\t0",
                "4\tNULL\tNULL\tNULL\tNULL\tNULL",
            ],
        ),
        (
            "SELECT id FROM a WHERE v = ALL (SELECT min(w) FROM b) ORDER BY id",
            &["2"],
        ),
        (
            "SELECT id FROM a WHERE v >= ALL (SELECT w FROM b) ORDER BY id",
            &["3"],
        ),
        (
            "SELECT id FROM a WHERE NOT (v < ANY (SELECT w FROM b)) ORDER BY id",
            &["3"],
        ),
        (
            "SELECT id FROM a WHERE v >= ALL (SELECT w FROM b WHERE b.id = a.id) ORDER BY id",
            &["3", "4"],
        ),
        (
            "SELECT id FROM a WHERE v > ALL (SELECT w, id FROM b)",
            &["ERROR 1241: Operand should contain 1 column(s)"],
        ),
    ];
    for persona in [Persona::MySql, Persona::MariaDb] {
        let s = session(persona);
        for (sql, want) in cases {
            let got = rows(&run_ours(&db, &s, sql, None).outcome);
            assert_eq!(got, *want, "{persona:?}: {sql}");
        }
        let server = if persona == Persona::MySql {
            "MySQL"
        } else {
            "MariaDB"
        };
        let got = rows(
            &run_ours(
                &db,
                &s,
                "SELECT id FROM a WHERE v > ALL (SELECT w FROM b LIMIT 1)",
                None,
            )
            .outcome,
        );
        assert_eq!(
            got,
            [format!(
                "ERROR 1235: This version of {server} doesn't yet support 'LIMIT & IN/ALL/ANY/SOME subquery'"
            )]
        );
    }
}
