//! `ONLY_FULL_GROUP_BY` as each server answers it (mysql:8.4.13 and
//! mariadb:11.8.10, SE1177): MySQL's functional dependence on a grouped
//! key and its `ORDER BY` check; MariaDB's own wording, no dependence and
//! no `ORDER BY` check; a column only `HAVING` reads is 1054 on both.

#![allow(clippy::unwrap_used)]

mod common;

use common::world::int;
use common::{Outcome, Spec, col, col_nn, load_mem, run_ours, session};
use sprig_engine::row::ColumnType;
use sprig_exec::Persona;
use sprig_plan::PlanOptions;

fn answer(o: &Outcome) -> String {
    match o {
        Outcome::Rows(r) => r
            .iter()
            .map(|l| String::from_utf8_lossy(l).into_owned())
            .collect::<Vec<_>>()
            .join(","),
        Outcome::Error(code, msg) => format!("{code}: {msg}"),
    }
}

#[test]
fn only_full_group_by_answers_as_each_server() {
    let t = Spec {
        name: "t",
        cols: vec![
            col_nn("id", "INT", ColumnType::int(false)),
            col("g", "INT", ColumnType::int(false)),
            col("x", "INT", ColumnType::int(false)),
        ],
        pk: vec![("id", None, false)],
        keys: Vec::new(),
        rows: vec![
            vec![int(1), int(1), int(10)],
            vec![int(2), int(1), int(10)],
            vec![int(3), int(2), int(30)],
        ],
    };
    let db = load_mem("av", &[t]);
    let run = |persona: Persona, sql: &str| {
        let mut options = PlanOptions::for_persona(persona);
        options.only_full_group_by = true;
        answer(&run_ours(&db, &session(persona), sql, Some(options)).outcome)
    };
    let my = |sql: &str| run(Persona::MySql, sql);
    let maria = |sql: &str| run(Persona::MariaDb, sql);

    let by_pk = "SELECT id, x FROM t GROUP BY id ORDER BY id";
    assert_eq!(my(by_pk), "1\t10,2\t10,3\t30");
    assert!(maria(by_pk).starts_with("1055: '"), "{}", maria(by_pk));
    assert!(
        maria(by_pk).ends_with("t.x' isn't in GROUP BY"),
        "{}",
        maria(by_pk)
    );

    let loose = "SELECT g, x FROM t GROUP BY g";
    assert!(my(loose).starts_with("1055: Expression #2 of SELECT list is not in GROUP BY clause"));
    assert!(maria(loose).ends_with("t.x' isn't in GROUP BY"));

    let no_group = "SELECT COUNT(*), x FROM t";
    assert!(
        my(no_group).starts_with(
            "1140: In aggregated query without GROUP BY, expression #2 of SELECT list"
        )
    );
    assert_eq!(
        maria(no_group),
        "1140: Mixing of GROUP columns (MIN(),MAX(),COUNT(),...) with no GROUP columns is illegal if there is no GROUP BY clause"
    );

    let order = "SELECT g FROM t GROUP BY g ORDER BY x";
    assert!(
        my(order).starts_with("1055: Expression #1 of ORDER BY clause is not in GROUP BY clause")
    );
    assert_eq!(maria(order), "1,2");

    let having = "SELECT g FROM t GROUP BY g HAVING x > 1";
    assert_eq!(my(having), "1054: Unknown column 'x' in 'having clause'");
    assert_eq!(maria(having), "1054: Unknown column 'x' in 'HAVING'");

    let any_value = "SELECT g, ANY_VALUE(x) FROM t GROUP BY g ORDER BY g";
    assert_eq!(my(any_value), "1\t10,2\t30");
}
