//! The planner on two small hand-written tables: results that can be
//! checked by eye, the access path chosen for each statement shape, and
//! the rows each plan examines. No server is needed.

#![allow(
    clippy::explicit_auto_deref,
    clippy::manual_is_multiple_of,
    clippy::explicit_iter_loop,
    clippy::collapsible_if,
    clippy::default_trait_access,
    clippy::type_complexity,
    clippy::items_after_statements,
    clippy::redundant_closure_for_method_calls,
    clippy::match_same_arms,
    clippy::if_not_else,
    clippy::single_match_else,
    clippy::unnested_or_patterns,
    clippy::uninlined_format_args,
    clippy::implicit_hasher,
    clippy::missing_errors_doc,
    clippy::doc_markdown,
    clippy::float_cmp,
    clippy::cast_lossless,
    clippy::unwrap_used,
    clippy::too_many_lines,
    clippy::cast_possible_truncation,
    clippy::cast_possible_wrap
)]

mod common;

use std::sync::Arc;

use common::world::{dec, int};
use common::{
    Outcome, Spec, col, col_nn, load_mem, run_ours, run_ours_params, session, show, text_col,
};
use sprig_engine::keys::collation::Collation;
use sprig_engine::row::{ColumnType, Value};
use sprig_exec::Persona;
use sprig_plan::PlanOptions;
use sprig_plan::mem::MemDb;

/// `emp(id, dept, name, sal)` with indexes on `dept` and `name`, and
/// `dept(id, title)` with a unique index on `title`. Employee 4 has no
/// department, employee 6 a department that doesn't exist, and
/// department 40 has no employee.
fn db() -> Arc<MemDb> {
    let emp = Spec {
        name: "emp",
        cols: vec![
            col_nn("id", "INT", ColumnType::int(false)),
            col("dept", "INT", ColumnType::int(false)),
            text_col("name", 10, Collation::Utf8mb4GeneralCi),
            col(
                "sal",
                "DECIMAL(8,2)",
                ColumnType::Decimal {
                    precision: 8,
                    scale: 2,
                },
            ),
        ],
        pk: vec![("id", None, false)],
        keys: vec![
            ("k_dept", false, vec![("dept", None, false)]),
            ("k_name", false, vec![("name", None, false)]),
        ],
        rows: vec![
            vec![int(1), int(10), Value::str("Ann"), dec(10000, 2)],
            vec![int(2), int(10), Value::str("bob"), dec(20000, 2)],
            vec![int(3), int(20), Value::str("Cy"), Value::Null],
            vec![int(4), Value::Null, Value::str("dee"), dec(5000, 2)],
            vec![int(5), int(20), Value::str("ann"), dec(30000, 2)],
            vec![int(6), int(30), Value::str("Eve"), dec(15000, 2)],
        ],
    };
    let dept = Spec {
        name: "dept",
        cols: vec![
            col_nn("id", "INT", ColumnType::int(false)),
            text_col("title", 10, Collation::Utf8mb4Bin),
        ],
        pk: vec![("id", None, false)],
        keys: vec![("uq_title", true, vec![("title", None, false)])],
        rows: vec![
            vec![int(10), Value::str("eng")],
            vec![int(20), Value::str("ops")],
            vec![int(40), Value::str("hr")],
        ],
    };
    load_mem("d", &[emp, dept])
}

/// The rows of a statement, the plan's signature (`table:type:key` per
/// table access) and the rows examined.
fn run(sql: &str) -> (Vec<String>, String, u64) {
    let db = db();
    let out = run_ours(&db, &session(Persona::MariaDb), sql, None);
    let rows = match &out.outcome {
        Outcome::Rows(rows) => rows
            .iter()
            .map(|r| String::from_utf8_lossy(r).replace('\t', "|"))
            .collect(),
        Outcome::Error(code, msg) => panic!("{sql}: error {code}: {msg}"),
    };
    let sig = out
        .explain
        .iter()
        .map(|r| {
            format!(
                "{}:{}:{}",
                r.table.as_deref().unwrap_or("-"),
                r.access.as_deref().unwrap_or("-"),
                r.key.as_deref().unwrap_or("-")
            )
        })
        .collect::<Vec<_>>()
        .join(" ");
    (rows, sig, out.rows_examined)
}

fn error(persona: Persona, sql: &str) -> (u16, String) {
    match run_ours(&db(), &session(persona), sql, None).outcome {
        Outcome::Error(code, msg) => (code, msg),
        Outcome::Rows(rows) => panic!("{sql}: {} rows, no error", rows.len()),
    }
}

#[test]
fn point_lookups_read_one_row() {
    let (rows, sig, examined) = run("SELECT name FROM emp WHERE id = 3");
    assert_eq!(rows, ["Cy"]);
    assert_eq!(sig, "emp:const:PRIMARY");
    assert_eq!(examined, 1);
    // A key that isn't there, a constant no integer equals, NULL.
    for sql in [
        "SELECT name FROM emp WHERE id = 99",
        "SELECT name FROM emp WHERE id = 2.5",
        "SELECT name FROM emp WHERE id = NULL",
    ] {
        let (rows, _, examined) = run(sql);
        assert!(rows.is_empty(), "{sql}");
        assert_eq!(examined, 0, "{sql}");
    }
    // The unique index, compared by bytes: 'OPS' is another title.
    let (rows, sig, examined) = run("SELECT id FROM dept WHERE title = 'ops'");
    assert_eq!((rows, examined), (vec!["20".to_owned()], 1));
    assert_eq!(sig, "dept:const:uq_title");
    assert!(run("SELECT id FROM dept WHERE title = 'OPS'").0.is_empty());
    // A pattern with a literal start is a range of a key whose strings
    // order by code point.
    let (rows, sig, examined) = run("SELECT id FROM dept WHERE title LIKE 'o%'");
    assert_eq!((rows, examined), (vec!["20".to_owned()], 1));
    assert_eq!(sig, "dept:range:uq_title");
    let (rows, _, examined) = run("SELECT id FROM dept WHERE title LIKE 'e_g' OR title LIKE 'h%'");
    assert_eq!(rows.len(), 2);
    assert!(examined <= 3);
}

#[test]
fn secondary_indexes_serve_equalities_lists_and_ranges() {
    let (rows, sig, examined) = run("SELECT id FROM emp WHERE dept = 10 ORDER BY id");
    assert_eq!(rows, ["1", "2"]);
    assert_eq!(sig, "emp:ref:k_dept");
    assert_eq!(examined, 2);
    // The index on `name` compares without case.
    let (rows, sig, examined) = run("SELECT id FROM emp WHERE name = 'ANN' ORDER BY id");
    assert_eq!(rows, ["1", "5"]);
    assert_eq!(sig, "emp:ref:k_name");
    assert_eq!(examined, 2);
    // A list with a duplicate: two probes, in key order.
    let (rows, sig, examined) = run("SELECT id FROM emp WHERE dept IN (20, 10, 20) AND id <> 1");
    assert_eq!(rows, ["2", "3", "5"]);
    assert_eq!(sig, "emp:range:k_dept");
    assert_eq!(examined, 4);
    // The index entries end with the primary key: a range on it narrows
    // the entries of one department.
    let (rows, sig, examined) = run("SELECT id FROM emp WHERE dept = 20 AND id > 3");
    assert_eq!(rows, ["5"]);
    assert_eq!(sig, "emp:range:k_dept");
    assert_eq!(examined, 1);
    let (rows, _, examined) = run("SELECT id FROM emp WHERE dept IS NULL");
    assert_eq!((rows, examined), (vec!["4".to_owned()], 1));
    let (rows, _, examined) = run("SELECT id FROM emp WHERE dept > 10 AND dept <= 30 ORDER BY id");
    assert_eq!(rows, ["3", "5", "6"]);
    assert_eq!(examined, 3);
    // A string that is plainly a number uses the index like the number;
    // any other string is compared row by row.
    let (rows, sig, examined) = run("SELECT id FROM emp WHERE dept = '10' ORDER BY id");
    assert_eq!(rows, ["1", "2"]);
    assert_eq!(sig, "emp:ref:k_dept");
    assert_eq!(examined, 2);
    let (rows, sig, _) = run("SELECT id FROM emp WHERE dept = '10 ' ORDER BY id");
    assert_eq!(rows, ["1", "2"]);
    assert_eq!(sig, "emp:index:k_dept");
}

#[test]
fn an_index_gives_the_order_and_a_limit_stops_the_scan() {
    let (rows, sig, examined) = run("SELECT id FROM emp ORDER BY id DESC LIMIT 2");
    assert_eq!(rows, ["6", "5"]);
    assert_eq!(sig, "emp:index:PRIMARY");
    assert_eq!(examined, 2);
    let (rows, _, examined) =
        run("SELECT id, dept FROM emp WHERE dept IS NOT NULL ORDER BY dept DESC, id DESC LIMIT 3");
    assert_eq!(rows, ["6|30", "5|20", "3|20"]);
    assert_eq!(examined, 3);
    let (rows, _, examined) = run("SELECT id FROM emp WHERE dept = 20 ORDER BY id DESC LIMIT 1");
    assert_eq!((rows, examined), (vec!["5".to_owned()], 1));
    // An order no index gives is sorted.
    let (rows, _, examined) = run("SELECT id FROM emp ORDER BY sal DESC, id LIMIT 2");
    assert_eq!(rows, ["5", "2"]);
    assert_eq!(examined, 6);
}

#[test]
fn min_and_max_come_off_the_edge_of_a_key() {
    let (rows, sig, examined) = run("SELECT MIN(dept), 1 FROM emp");
    assert_eq!(rows, ["10|1"]);
    assert_eq!(sig, "-:-:-");
    assert_eq!(examined, 1);
    let (rows, _, examined) = run("SELECT MAX(id) FROM emp WHERE dept = 20");
    assert_eq!((rows, examined), (vec!["5".to_owned()], 1));
    let (rows, _, examined) = run("SELECT MAX(dept) FROM emp WHERE dept < 30");
    assert_eq!((rows, examined), (vec!["20".to_owned()], 1));
    let (rows, _, examined) = run("SELECT MAX(dept) FROM emp WHERE dept > 99");
    assert_eq!((rows, examined), (vec!["NULL".to_owned()], 0));
    // Not off a key: every row is read.
    let (rows, _, examined) = run("SELECT MAX(sal), MIN(id), COUNT(*) FROM emp");
    assert_eq!(rows, ["300.00|1|6"]);
    assert_eq!(examined, 6);
}

#[test]
fn joins_keep_unmatched_rows_only_when_asked() {
    let (rows, _, _) =
        run("SELECT e.name, d.title FROM emp e JOIN dept d ON d.id = e.dept ORDER BY e.id");
    assert_eq!(rows, ["Ann|eng", "bob|eng", "Cy|ops", "ann|ops"]);
    let (rows, _, _) =
        run("SELECT e.id, d.title FROM emp e LEFT JOIN dept d ON d.id = e.dept ORDER BY e.id");
    assert_eq!(
        rows,
        ["1|eng", "2|eng", "3|ops", "4|NULL", "5|ops", "6|NULL"]
    );
    // The department nobody is in.
    let (rows, _, _) =
        run("SELECT d.id FROM dept d LEFT JOIN emp e ON e.dept = d.id WHERE e.id IS NULL");
    assert_eq!(rows, ["40"]);
    let (rows, _, _) = run(
        "SELECT d.id, e.id FROM emp e RIGHT JOIN dept d ON e.dept = d.id AND e.sal > 150 ORDER BY d.id, e.id",
    );
    assert_eq!(rows, ["10|2", "20|5", "40|NULL"]);
    // A WHERE condition on the inner side makes it an inner join.
    let (rows, _, _) = run(
        "SELECT e.id FROM emp e LEFT JOIN dept d ON d.id = e.dept WHERE d.title = 'ops' ORDER BY e.id",
    );
    assert_eq!(rows, ["3", "5"]);
    let (rows, _, _) = run("SELECT emp.id, title FROM emp JOIN dept USING (id) ORDER BY 1");
    assert!(rows.is_empty());
    let (rows, _, _) = run("SELECT COUNT(*) FROM emp, dept");
    assert_eq!(rows, ["18"]);
}

#[test]
fn a_left_join_nobody_reads_is_not_read() {
    let (rows, sig, examined) = run("SELECT e.id FROM emp e LEFT JOIN dept d ON d.id = e.dept");
    assert_eq!(rows.len(), 6);
    assert_eq!(sig, "e:index:k_dept");
    assert_eq!(examined, 6);
    // Read as soon as a column of it is shown.
    let (_, sig, _) = run("SELECT e.id, d.title FROM emp e LEFT JOIN dept d ON d.id = e.dept");
    assert!(sig.contains("d:"), "{sig}");
}

#[test]
fn grouping_and_distinct() {
    let (rows, _, _) =
        run("SELECT dept, COUNT(*), SUM(sal), COUNT(sal) FROM emp GROUP BY dept ORDER BY dept");
    assert_eq!(
        rows,
        [
            "NULL|1|50.00|1",
            "10|2|300.00|2",
            "20|2|300.00|1",
            "30|1|150.00|1"
        ]
    );
    let (rows, _, _) =
        run("SELECT dept, COUNT(*) AS n FROM emp GROUP BY dept HAVING n > 1 ORDER BY dept DESC");
    assert_eq!(rows, ["20|2", "10|2"]);
    // 'Ann' and 'ann' are one name under the column's collation.
    let (rows, _, _) = run("SELECT COUNT(DISTINCT name), COUNT(DISTINCT dept) FROM emp");
    assert_eq!(rows, ["5|3"]);
    // Several values (SE1361): rows with a NULL among them don't count;
    // each value compares in its own type and collation.
    let (rows, _, _) = run(
        "SELECT COUNT(DISTINCT dept, name), COUNT(DISTINCT dept, sal), COUNT(DISTINCT name, 1) FROM emp",
    );
    assert_eq!(rows, ["5|4|5"]);
    let (rows, _, _) =
        run("SELECT dept, COUNT(DISTINCT name, sal) FROM emp GROUP BY dept ORDER BY dept");
    assert_eq!(rows, ["NULL|1", "10|2", "20|1", "30|1"]);
    let (rows, _, _) = run("SELECT DISTINCT dept FROM emp ORDER BY dept");
    assert_eq!(rows, ["NULL", "10", "20", "30"]);
    let (rows, _, _) = run("SELECT COUNT(*) FROM emp WHERE id > 100");
    assert_eq!(rows, ["0"]);
    let (rows, _, _) = run("SELECT SUM(sal) FROM emp WHERE 1 = 0");
    assert_eq!(rows, ["NULL"]);
}

#[test]
fn subqueries_derived_tables_and_unions() {
    let (rows, _, _) = run(
        "SELECT id FROM emp WHERE dept IN (SELECT id FROM dept WHERE title = 'ops') ORDER BY id",
    );
    assert_eq!(rows, ["3", "5"]);
    // NOT IN with a NULL in the list is never true.
    let (rows, _, _) = run("SELECT id FROM dept WHERE id NOT IN (SELECT dept FROM emp)");
    assert!(rows.is_empty());
    let (rows, _, _) =
        run("SELECT id FROM dept WHERE id NOT IN (SELECT dept FROM emp WHERE dept IS NOT NULL)");
    assert_eq!(rows, ["40"]);
    let (rows, _, _) =
        run("SELECT id FROM dept d WHERE NOT EXISTS (SELECT 1 FROM emp e WHERE e.dept = d.id)");
    assert_eq!(rows, ["40"]);
    let (rows, _, _) = run(
        "SELECT id FROM dept d WHERE EXISTS (SELECT 1 FROM emp e WHERE e.dept = d.id AND e.sal > 250)",
    );
    assert_eq!(rows, ["20"]);
    let (rows, _, _) = run(
        "SELECT d.id, (SELECT COUNT(*) FROM emp e WHERE e.dept = d.id), (SELECT MAX(e.sal) FROM emp e WHERE e.dept = d.id) FROM dept d ORDER BY d.id",
    );
    assert_eq!(rows, ["10|2|200.00", "20|2|300.00", "40|0|NULL"]);
    // A subquery inside a subquery that reads the outermost query (two
    // levels out): per outer row, not once with the wrong row's values
    // (SE1389).
    let (rows, _, _) = run(
        "SELECT d.id, (SELECT COUNT(*) FROM emp e WHERE e.id IN (SELECT e2.id FROM emp e2 WHERE e2.dept = d.id)) FROM dept d ORDER BY d.id",
    );
    assert_eq!(rows, ["10|2", "20|2", "40|0"]);
    let (rows, _, _) = run(
        "SELECT d.id FROM dept d WHERE (SELECT MAX(e.sal) FROM emp e WHERE EXISTS (SELECT 1 FROM emp e2 WHERE e2.id = e.id AND e2.dept = d.id)) > 150 ORDER BY d.id",
    );
    assert_eq!(rows, ["10", "20"]);
    let (rows, _, _) = run("SELECT name FROM emp WHERE sal = (SELECT MAX(sal) FROM emp)");
    assert_eq!(rows, ["ann"]);
    let (rows, _, _) = run(
        "SELECT x.dept, x.n FROM (SELECT dept, COUNT(*) AS n FROM emp GROUP BY dept) x WHERE x.dept = 20",
    );
    assert_eq!(rows, ["20|2"]);
    let (rows, _, _) = run(
        "WITH top AS (SELECT id, sal FROM emp WHERE sal >= 150) SELECT COUNT(*), MIN(id) FROM top",
    );
    assert_eq!(rows, ["3|2"]);
    let (rows, _, _) = run("SELECT id FROM dept UNION SELECT dept FROM emp ORDER BY id");
    assert_eq!(rows, ["NULL", "10", "20", "30", "40"]);
    let (rows, _, _) =
        run("SELECT id FROM dept UNION ALL SELECT dept FROM emp WHERE dept = 10 ORDER BY 1");
    assert_eq!(rows, ["10", "10", "10", "20", "40"]);
}

/// `INTERSECT` and `EXCEPT`, with and without `ALL`; table value
/// constructors on their own and as a set operation's input; `ORDER BY`
/// and `LIMIT` over the whole result.
#[test]
fn intersect_except_and_values() {
    // emp.dept: 10, 10, 20, NULL, 20, 30; dept.id: 10, 20, 40.
    let q = |sql: &str| run(sql).0;
    assert_eq!(
        q("SELECT dept FROM emp INTERSECT SELECT id FROM dept ORDER BY 1"),
        ["10", "20"]
    );
    assert_eq!(
        q("SELECT dept FROM emp INTERSECT ALL SELECT id FROM dept UNION ALL SELECT 10 ORDER BY 1"),
        ["10", "10", "20"]
    );
    assert_eq!(
        q(
            "SELECT dept FROM emp INTERSECT ALL (SELECT id FROM dept UNION ALL SELECT 20) ORDER BY 1"
        ),
        ["10", "20", "20"]
    );
    assert_eq!(
        q("SELECT dept FROM emp EXCEPT SELECT id FROM dept ORDER BY 1"),
        ["NULL", "30"]
    );
    assert_eq!(
        q("SELECT dept FROM emp EXCEPT ALL SELECT id FROM dept ORDER BY 1"),
        ["NULL", "10", "20", "30"]
    );
    assert_eq!(q("SELECT id FROM dept EXCEPT SELECT dept FROM emp"), ["40"]);
    // NULL matches NULL.
    assert_eq!(q("SELECT dept FROM emp INTERSECT SELECT NULL"), ["NULL"]);
    // INTERSECT binds tighter than UNION and EXCEPT.
    assert_eq!(
        q("SELECT 40 UNION SELECT dept FROM emp INTERSECT SELECT id FROM dept ORDER BY 1"),
        ["10", "20", "40"]
    );
    assert_eq!(
        q("SELECT id FROM dept EXCEPT SELECT 10 INTERSECT SELECT 10 ORDER BY 1"),
        ["20", "40"]
    );
    // Case-insensitive names are equal under emp.name's collation.
    assert_eq!(
        q("SELECT name FROM emp WHERE id = 1 INTERSECT SELECT name FROM emp WHERE id = 5"),
        ["Ann"]
    );
    assert_eq!(
        q("SELECT id FROM dept EXCEPT SELECT dept FROM emp ORDER BY 1 LIMIT 1"),
        ["40"]
    );
    // Table value constructors: MariaDB's form and MySQL's ROW form.
    assert_eq!(q("VALUES (1, 'a'), (2, 'b')"), ["1|a", "2|b"]);
    assert_eq!(q("VALUES ROW(3), ROW(1) ORDER BY 1"), ["1", "3"]);
    assert_eq!(
        q("SELECT id, title FROM dept WHERE id = 10 UNION ALL VALUES (7, 'x'), (8, NULL)"),
        ["10|eng", "7|x", "8|NULL"]
    );
    assert_eq!(
        q(
            "SELECT e.name, g.t FROM emp e JOIN (SELECT 10 AS d, 'ten' AS t UNION ALL VALUES (20, 'twenty')) g ON g.d = e.dept ORDER BY e.id"
        ),
        ["Ann|ten", "bob|ten", "Cy|twenty", "ann|twenty"]
    );
    assert_eq!(
        error(
            Persona::MySql,
            "SELECT id FROM emp INTERSECT SELECT id, title FROM dept"
        )
        .0,
        1222
    );
}

#[test]
fn a_simple_derived_table_keeps_its_tables_keys() {
    let (rows, sig, examined) =
        run("SELECT x.id FROM (SELECT id, dept FROM emp WHERE sal > 0) x WHERE x.id = 2");
    assert_eq!(rows, ["2"]);
    assert_eq!(sig, "emp:const:PRIMARY");
    assert_eq!(examined, 1);
    // A condition on a grouping column moves into the grouped query.
    let (rows, sig, examined) = run(
        "SELECT x.n FROM (SELECT dept, COUNT(*) AS n FROM emp GROUP BY dept) x WHERE x.dept = 10",
    );
    assert_eq!(rows, ["2"]);
    assert!(sig.contains("emp:ref:k_dept"), "{sig}");
    assert_eq!(examined, 2);
}

#[test]
fn subqueries_reach_the_other_table_by_key() {
    // The subquery's two departments are read, then the employees of
    // each by the index on `dept`.
    let (rows, sig, examined) =
        run("SELECT id FROM emp WHERE dept IN (SELECT id FROM dept WHERE id < 30) ORDER BY id");
    assert_eq!(rows, ["1", "2", "3", "5"]);
    assert!(sig.contains("dept:range:PRIMARY"), "{sig}");
    assert!(examined <= 6, "{sig} {examined}");
    // EXISTS tied to the outer row by an equality: on tables this small a
    // hash table of the six employees is cheaper than three key probes
    // (the plan-shape test against the server covers the probe).
    let (rows, sig, examined) = run(
        "SELECT id FROM dept d WHERE EXISTS (SELECT 1 FROM emp e WHERE e.dept = d.id) ORDER BY id",
    );
    assert_eq!(rows, ["10", "20"]);
    assert!(examined <= 9, "{sig} {examined}");
}

#[test]
fn parameters_are_planned_as_constants() {
    let db = db();
    let sess = session(Persona::MySql);
    let out = run_ours_params(
        &db,
        &sess,
        "SELECT name FROM emp WHERE id = ? OR name = ?",
        None,
        &[Value::Int(5), Value::str("BOB")],
    );
    let Outcome::Rows(mut rows) = out.outcome else {
        panic!("an error");
    };
    rows.sort();
    assert_eq!(rows, [b"ann".to_vec(), b"bob".to_vec()]);
    let out = run_ours_params(
        &db,
        &sess,
        "SELECT id FROM emp WHERE id > ? ORDER BY id LIMIT ?",
        None,
        &[Value::Int(2), Value::Int(2)],
    );
    assert_eq!(
        out.outcome,
        Outcome::Rows(vec![b"3".to_vec(), b"4".to_vec()])
    );
    assert_eq!(out.rows_examined, 2);
}

#[test]
fn name_errors_read_as_on_each_server() {
    let m = Persona::MariaDb;
    let y = Persona::MySql;
    assert_eq!(
        error(m, "SELECT zz FROM emp"),
        (1054, "Unknown column 'zz' in 'SELECT'".into())
    );
    assert_eq!(
        error(y, "SELECT zz FROM emp"),
        (1054, "Unknown column 'zz' in 'field list'".into())
    );
    assert_eq!(
        error(m, "SELECT * FROM emp WHERE e.id = 1"),
        (1054, "Unknown column 'e.id' in 'WHERE'".into())
    );
    assert_eq!(
        error(y, "SELECT * FROM emp ORDER BY zz"),
        (1054, "Unknown column 'zz' in 'order clause'".into())
    );
    assert_eq!(
        error(m, "SELECT id FROM emp, dept"),
        (1052, "Column 'id' in SELECT is ambiguous".into())
    );
    assert_eq!(
        error(y, "SELECT * FROM emp JOIN dept ON id = 1"),
        (1052, "Column 'id' in on clause is ambiguous".into())
    );
    assert_eq!(
        error(m, "SELECT * FROM nope"),
        (1146, "Table 'd.nope' doesn't exist".into())
    );
    assert_eq!(
        error(m, "SELECT * FROM emp, emp"),
        (1066, "Not unique table/alias: 'emp'".into())
    );
    assert_eq!(
        error(y, "SELECT id FROM emp UNION SELECT id, title FROM dept").0,
        1222
    );
    assert_eq!(error(m, "SELECT id FROM emp ORDER BY 3").0, 1054);
    assert_eq!(error(m, "SELECT name AS n FROM emp WHERE n = 'x'").0, 1054);
    assert_eq!(
        error(m, "SELECT id FROM emp WHERE id = (SELECT id FROM dept)").0,
        1242
    );
    assert_eq!(error(y, "SELECT id, COUNT(*) FROM emp").0, 1140);
    assert_eq!(
        error(y, "SELECT name, COUNT(*) FROM emp GROUP BY dept").0,
        1055
    );
    // The primary key decides every other column of its table.
    let ok = run_ours(
        &db(),
        &session(y),
        "SELECT id, name, COUNT(*) FROM emp GROUP BY id",
        None,
    );
    assert!(matches!(ok.outcome, Outcome::Rows(r) if r.len() == 6));
}

#[test]
fn explain_is_a_result_set() {
    let (rows, _, _) = run("EXPLAIN SELECT id FROM emp WHERE dept = 10");
    assert_eq!(
        rows,
        ["1|SIMPLE|emp|ref|k_dept|k_dept|5|const|2|Using index"]
    );
    let (rows, _, _) = run(
        "EXPLAIN SELECT e.name, d.title FROM emp e JOIN dept d ON d.id = e.dept WHERE e.id = 1",
    );
    assert_eq!(
        rows,
        [
            "1|SIMPLE|e|const|PRIMARY|PRIMARY|4|const|1|",
            "1|SIMPLE|d|eq_ref|PRIMARY|PRIMARY|4|d.e.dept|1|"
        ]
    );
}

#[test]
fn every_condition_kept_gives_the_same_rows() {
    let db = db();
    let sess = session(Persona::MariaDb);
    for sql in [
        "SELECT id FROM emp WHERE dept IN (10, 20) AND id BETWEEN 2 AND 5",
        "SELECT id FROM emp WHERE dept = 10 OR dept = 30",
        "SELECT e.id, d.id FROM emp e JOIN dept d ON d.id = e.dept WHERE d.title > 'f'",
    ] {
        let a = run_ours(&db, &sess, sql, None);
        let b = run_ours(
            &db,
            &sess,
            sql,
            Some(PlanOptions {
                keep_filters: true,
                ..PlanOptions::for_persona(Persona::MariaDb)
            }),
        );
        assert!(common::same(&a.outcome, &b.outcome, false), "{sql}");
    }
}

#[test]
fn parenthesized_inner_joins_are_written_out_flat() {
    let flat = run("SELECT e.name FROM emp e JOIN dept d ON d.id = e.dept JOIN emp f ON f.id = e.id ORDER BY e.id").0;
    for sql in [
        "SELECT e.name FROM (emp e JOIN dept d ON d.id = e.dept) JOIN emp f ON f.id = e.id ORDER BY e.id",
        "SELECT e.name FROM emp e JOIN (dept d CROSS JOIN emp f) ON d.id = e.dept AND f.id = e.id ORDER BY e.id",
        "SELECT e.name FROM (emp e JOIN dept d ON d.id = e.dept JOIN emp f ON f.id = e.id) ORDER BY e.id",
    ] {
        assert_eq!(run(sql).0, flat, "{sql}");
    }
    let left = "SELECT e.name, f.name FROM emp e JOIN dept d ON d.id = e.dept LEFT JOIN emp f ON f.id = e.id + 10 ORDER BY e.id";
    let nested = "SELECT e.name, f.name FROM (emp e JOIN dept d ON d.id = e.dept) LEFT JOIN emp f ON f.id = e.id + 10 ORDER BY e.id";
    assert_eq!(run(nested).0, run(left).0);
}

/// An inner join's `ON` may hold a scalar subquery that reads a row of
/// the join (hierarchy functions expand to one): it filters as the same
/// condition in `WHERE` does.
#[test]
fn a_correlated_scalar_subquery_in_an_inner_join_on() {
    let on = "SELECT e.name, f.name FROM emp e JOIN emp f ON e.sal >= (SELECT g.sal FROM emp g WHERE g.id = f.id) WHERE f.id = 2 ORDER BY e.id";
    let wh = "SELECT e.name, f.name FROM emp e JOIN emp f ON TRUE WHERE e.sal >= (SELECT g.sal FROM emp g WHERE g.id = f.id) AND f.id = 2 ORDER BY e.id";
    let (rows, _, _) = run(on);
    assert!(!rows.is_empty());
    assert_eq!(rows, run(wh).0);
    let count = "SELECT COUNT(*) FROM emp a JOIN emp b ON a.id >= (SELECT h.id FROM emp AS h WHERE h.id = b.id) AND a.id < (SELECT h.id + 3 FROM emp AS h WHERE h.id = b.id) WHERE b.id = 1";
    assert_eq!(
        run(count).0,
        run("SELECT COUNT(*) FROM emp WHERE id >= 1 AND id < 4").0
    );
}

/// A parenthesized join of any kind as the first item of `FROM` is
/// written out flat: joins associate to the left.
#[test]
fn a_leading_parenthesized_outer_join_is_written_out_flat() {
    let flat = "SELECT e.name, d.title FROM emp e LEFT JOIN dept d ON d.id = e.dept ORDER BY e.id";
    let nested =
        "SELECT e.name, d.title FROM (emp e LEFT JOIN dept d ON d.id = e.dept) ORDER BY e.id";
    assert_eq!(run(nested).0, run(flat).0);
    let more = "SELECT e.name, f.name FROM (emp e LEFT JOIN dept d ON d.id = e.dept) JOIN emp f ON f.id = e.id ORDER BY e.id";
    let more_flat = "SELECT e.name, f.name FROM emp e LEFT JOIN dept d ON d.id = e.dept JOIN emp f ON f.id = e.id ORDER BY e.id";
    assert_eq!(run(more).0, run(more_flat).0);
}

/// A condition on a derived table's column reaches the tables inside it
/// when the derived table's query starts with `WITH`, is a `UNION ALL`, or
/// reads a `LEFT JOIN`'s kept side; a common table expression named twice
/// under the same key is read once. Nothing moves past a `LIMIT` or into a
/// query with window functions.
#[test]
fn conditions_reach_with_bodies_union_parts_and_overlays() {
    // A `WITH` body that joins: the key reaches `emp` through `c`.
    let (rows, sig, examined) = run(
        "SELECT x.name FROM (WITH c AS (SELECT id, name FROM emp WHERE sal > 0 OR sal IS NULL) \
         SELECT c.id, c.name FROM c LEFT JOIN dept d ON d.id = c.id) x WHERE x.id = 3",
    );
    assert_eq!(rows, ["Cy"]);
    assert!(sig.contains("emp:const:PRIMARY"), "{sig}");
    assert!(examined <= 2, "{examined}");
    // Each `UNION ALL` part reads its table by key.
    let (rows, sig, examined) = run(
        "SELECT u.id FROM (SELECT id FROM emp UNION ALL SELECT id FROM dept) u WHERE u.id = 20",
    );
    assert_eq!(rows, ["20"]);
    assert!(
        sig.contains("emp:const:PRIMARY") && sig.contains("dept:const:PRIMARY"),
        "{sig}"
    );
    assert_eq!(examined, 1);
    // The overlay shape of a merged view: the parent's rows with a layer's
    // fields over them, and the layer's own rows the parent hasn't. The
    // parent's rows (`p`) are named twice and read once, by key.
    let overlay = "SELECT v.id, v.name FROM (WITH p AS (SELECT id, name FROM emp WHERE id > 0), \
         l AS (SELECT p.id, IF(d.id IS NULL, p.name, d.title) AS name FROM p LEFT JOIN dept d \
         ON d.id = p.id UNION ALL SELECT d.id, d.title FROM dept d WHERE NOT EXISTS \
         (SELECT 1 FROM p WHERE p.id = d.id)) SELECT id, name FROM l) v WHERE v.id";
    let (rows, sig, examined) = run(&format!("{overlay} = 20"));
    assert_eq!(rows, ["20|ops"]);
    // (`<derivedN>:ALL` reads a derived table's rows, already cut.)
    assert!(!sig.contains("emp:ALL") && !sig.contains("d:ALL"), "{sig}");
    assert!(examined <= 2, "{examined}");
    let (rows, _, examined) = run(&format!("{overlay} IN (2, 40) ORDER BY 1"));
    assert_eq!(rows, ["2|bob", "40|hr"]);
    assert!(examined <= 4, "{examined}");
    let (rows, _, _) = run(&format!("{overlay} > 0 ORDER BY 1"));
    assert_eq!(rows.len(), 9);
    // Nothing moves past a part's LIMIT.
    let (rows, _, _) = run(
        "SELECT u.id FROM ((SELECT id FROM emp ORDER BY id LIMIT 2) UNION ALL \
         (SELECT id FROM dept ORDER BY id LIMIT 1)) u WHERE u.id IN (2, 3, 10, 20) ORDER BY 1",
    );
    assert_eq!(rows, ["2", "10"]);
    // Nor past the whole query's LIMIT.
    let (rows, _, _) = run(
        "SELECT u.id FROM (SELECT id FROM emp UNION ALL SELECT id FROM dept ORDER BY id LIMIT 3) u \
         WHERE u.id = 3",
    );
    assert_eq!(rows, ["3"]);
    let (rows, _, _) = run(
        "SELECT u.id FROM (SELECT id FROM emp UNION ALL SELECT id FROM dept ORDER BY id LIMIT 2) u \
         WHERE u.id = 3",
    );
    assert!(rows.is_empty());
    // Nor into a query with a window function.
    let (rows, _, _) = run("SELECT x.id, x.rn FROM (WITH c AS (SELECT id FROM emp) \
         SELECT id, ROW_NUMBER() OVER (ORDER BY id) AS rn FROM c) x WHERE x.id = 3");
    assert_eq!(rows, ["3|3"]);
    // A window function's argument is a column the block reads: no index
    // that lacks it is chosen.
    let (rows, _, _) = run("SELECT id, SUM(sal) OVER (ORDER BY id) FROM emp");
    assert_eq!(
        rows,
        [
            "1|100.00", "2|300.00", "3|300.00", "4|350.00", "5|650.00", "6|800.00"
        ]
    );
    // A union of a string and a number column compares as strings: the
    // condition stays outside the number part.
    let (rows, _, _) = run(
        "SELECT u.v FROM (SELECT name AS v FROM emp UNION ALL SELECT id FROM dept) u \
         WHERE u.v = 'ann' ORDER BY 1",
    );
    assert_eq!(rows.len(), 2);
}

/// SE1022: introducers of the character sets the engine stores keep
/// their bytes in their set; `N'..'` is utf8mb3 with its own default
/// collation; another set is refused with a message naming it.
#[test]
fn introducers_of_the_engines_sets() {
    let (rows, _, _) = run(
        "SELECT HEX(_latin1 X'FC'), CHARSET(_latin1'abc'), HEX(_latin1'\u{fc}'), \
         LENGTH(_latin1'\u{fc}'), HEX(N'abc'), COLLATION(N'abc'), CHARSET(_ascii'ab'), \
         HEX(CONVERT(_latin1 X'FC' USING utf8mb4))",
    );
    assert_eq!(
        rows,
        ["FC|latin1|C3BC|2|616263|utf8mb3_general_ci|ascii|C3BC"]
    );
    let out = run_ours(
        &db(),
        &session(Persona::MariaDb),
        "SELECT _latin2'abc'",
        None,
    );
    assert!(
        matches!(&out.outcome, Outcome::Error(1235, m) if m.contains("'_latin2'")),
        "{:?}",
        out.outcome
    );
}

/// A long chain over a derived table whose column is itself a long chain is
/// not multiplied out: past the copy budget the derived table is read on
/// its own, with the same rows (SE1201). Short ones still merge.
#[test]
fn long_chains_over_computed_columns_are_not_multiplied_out() {
    // Debug frames are large: the chains here are planned on a big stack.
    std::thread::Builder::new()
        .stack_size(256 << 20)
        .spawn(|| {
            let (rows, sig, _) =
                run("SELECT x.y FROM (SELECT id + 0 AS y FROM emp) x WHERE x.y = 1 OR x.y = 2");
            assert_eq!(rows, ["1", "2"]);
            assert!(!sig.contains("derived"), "short chains merge: {sig}");
            let add = " + 0".repeat(300);
            let or = " OR y = 2".repeat(300);
            for q in [
                format!("SELECT y FROM (SELECT id{add} AS y FROM emp) x WHERE y = 1{or} ORDER BY y"),
                format!("WITH x AS (SELECT id{add} AS y FROM emp) SELECT y FROM x WHERE y = 1{or} ORDER BY y"),
                // Conditions moving into a derived table that can't merge.
                format!(
                    "SELECT y FROM (SELECT DISTINCT id{add} AS y FROM emp) x WHERE y = 1{or} ORDER BY y"
                ),
                format!(
                    "SELECT y FROM (SELECT id{add} AS y FROM emp UNION ALL SELECT id{add} FROM emp WHERE id < 0) x \
                     WHERE y = 1{or} ORDER BY y"
                ),
                // As many separate conditions as one long one.
                format!(
                    "SELECT y FROM (SELECT DISTINCT id{add} AS y FROM emp) x WHERE y IN (1, 2){} ORDER BY y",
                    " AND y < 3".repeat(300)
                ),
            ] {
                let t = std::time::Instant::now();
                let (rows, sig, _) = run(&q);
                assert_eq!(rows, ["1", "2"], "{}", &q[..40]);
                assert!(sig.contains("derived"), "{sig}");
                // Multiplied out this took over a minute in a debug build.
                assert!(t.elapsed().as_secs() < 20, "{:?}", t.elapsed());
            }
            // `y + y - y` triples the copies at every level; 20 levels would be 3^20 nodes.
            let nest = (0..20).fold("SELECT id AS y FROM emp WHERE id = 1".to_owned(), |q, i| {
                format!("SELECT y + y - y AS y FROM ({q}) t{i}")
            });
            let (rows, _, _) = run(&nest);
            assert_eq!(rows, ["1"]);
        })
        .unwrap()
        .join()
        .unwrap();
}

/// `bk(k VARBINARY(4) PRIMARY KEY, b BINARY(2) UNIQUE, n INT)`: five rows
/// checked by eye, then 40 with keys `F000` to `F027`. Key `'49'` (bytes 34 39) is the number 49, as is the
/// hex literal `X'31'`.
fn bin_db() -> Arc<MemDb> {
    let bk = Spec {
        name: "bk",
        cols: vec![
            col_nn("k", "VARBINARY(4)", ColumnType::VarBinary { bytes: 4 }),
            col("b", "BINARY(2)", ColumnType::Binary { bytes: 2 }),
            col("n", "INT", ColumnType::int(false)),
        ],
        pk: vec![("k", None, false)],
        keys: vec![("uq_b", true, vec![("b", None, false)])],
        rows: vec![
            vec![Value::bytes(&[1, 2]), Value::bytes(&[10, 11]), int(1)],
            vec![Value::bytes(&[1, 3]), Value::bytes(&[10, 12]), int(2)],
            vec![Value::bytes(&[2, 1]), Value::bytes(&[11, 11]), int(3)],
            vec![Value::bytes(b"1"), Value::bytes(b"12"), int(49)],
            vec![Value::bytes(b"49"), Value::Null, int(50)],
        ],
    };
    // Enough other rows that reading a few keys beats reading them all.
    let mut bk = bk;
    for i in 0..40u8 {
        bk.rows.push(vec![
            Value::bytes(&[0xF0, i]),
            Value::bytes(&[0xF0, i]),
            int(100 + i64::from(i)),
        ]);
    }
    load_mem("d", &[bk])
}

/// [`run`] on [`bin_db`], for one persona.
fn run_bin(persona: Persona, sql: &str) -> (Vec<String>, String, u64) {
    let out = run_ours(&bin_db(), &session(persona), sql, None);
    let rows = match &out.outcome {
        Outcome::Rows(rows) => rows
            .iter()
            .map(|r| String::from_utf8_lossy(r).replace('\t', "|"))
            .collect(),
        Outcome::Error(code, msg) => panic!("{sql}: error {code}: {msg}"),
    };
    let sig = out
        .explain
        .iter()
        .map(|r| {
            format!(
                "{}:{}:{}",
                r.table.as_deref().unwrap_or("-"),
                r.access.as_deref().unwrap_or("-"),
                r.key.as_deref().unwrap_or("-")
            )
        })
        .collect::<Vec<_>>()
        .join(" ");
    (rows, sig, out.rows_examined)
}

/// A bare hex literal (`X'..'`, `0x..`) compared with a binary key is a
/// binary string, so it is a point or a range of the key, as
/// `_binary X'..'` is. Where something it meets is a number (or a `NULL`
/// in a list) it stays a number, with the same rows as a scan finds.
#[test]
fn hex_literals_are_points_on_binary_keys() {
    for persona in [Persona::MariaDb, Persona::MySql] {
        let run = |sql: &str| run_bin(persona, sql);
        for sql in [
            "SELECT n FROM bk WHERE k = X'0102'",
            "SELECT n FROM bk WHERE k = 0x0102",
            "SELECT n FROM bk WHERE X'0102' = k",
            "SELECT n FROM bk WHERE k = _binary X'0102'",
            "SELECT n FROM bk WHERE k IN (X'0102')",
        ] {
            assert_eq!(
                run(sql),
                (vec!["1".to_owned()], "bk:const:PRIMARY".to_owned(), 1),
                "{sql}"
            );
        }
        let (rows, sig, examined) = run("SELECT n FROM bk WHERE b = X'0A0C'");
        assert_eq!(
            (rows, sig.as_str(), examined),
            (vec!["2".to_owned()], "bk:const:uq_b", 1)
        );
        let (rows, _, examined) = run("SELECT n FROM bk WHERE k = X'0105'");
        assert!(rows.is_empty());
        assert_eq!(examined, 0);
        // Lists and ranges.
        let (rows, sig, examined) = run("SELECT n FROM bk WHERE k IN (X'0201', 0x0102, X'0103')");
        assert_eq!(
            (rows, sig.as_str(), examined),
            (
                vec!["1".into(), "2".into(), "3".into()],
                "bk:range:PRIMARY",
                3
            )
        );
        let (rows, sig, examined) = run("SELECT n FROM bk WHERE k BETWEEN X'0102' AND X'0103'");
        assert_eq!(
            (rows, sig.as_str(), examined),
            (vec!["1".into(), "2".into()], "bk:range:PRIMARY", 2)
        );
        let (rows, sig, examined) = run("SELECT n FROM bk WHERE k > X'0200' AND k < 0xF000");
        assert_eq!(
            (rows, sig.as_str(), examined),
            (
                vec!["3".into(), "49".into(), "50".into()],
                "bk:range:PRIMARY",
                3
            )
        );
        let (rows, sig, examined) = run("SELECT n FROM bk WHERE k IN (X'31', 'x')");
        assert_eq!(
            (rows, sig.as_str(), examined),
            (vec!["49".into()], "bk:range:PRIMARY", 1)
        );
        // A number context (SE1208, the answers of mysql:8.4 and
        // mariadb:11.8). A list compares item by item, so `X'31'` beside
        // the string key is a string whatever else the list holds; where
        // it meets a number MySQL reads its bytes (49) and MariaDB its
        // text ('1' is 1), while `0x31` is 49 on both. The key as a number
        // is its text's: '49' is 49, 0x0102 is 0.
        let maria = persona == Persona::MariaDb;
        let none: &[&str] = &[];
        for (sql, want) in [
            ("SELECT n FROM bk WHERE k IN (X'31', NULL)", &["49"][..]),
            ("SELECT n FROM bk WHERE k IN (X'31', 7)", &["49"]),
            ("SELECT n FROM bk WHERE k IN (0x31, 7)", &["49"]),
            ("SELECT n FROM bk WHERE k IN (X'0102', 49)", &["1", "50"]),
            (
                "SELECT n FROM bk WHERE k = X'31' + 0",
                if maria { &["49"] } else { &["50"] },
            ),
            ("SELECT n FROM bk WHERE k = 0x31 + 0", &["50"]),
            ("SELECT n FROM bk WHERE k = 49", &["50"]),
            (
                "SELECT n FROM bk WHERE k BETWEEN X'31' AND 7",
                if maria { &["49"] } else { none },
            ),
            ("SELECT n FROM bk WHERE k BETWEEN 0x31 AND 7", none),
            (
                "SELECT n FROM bk WHERE n = X'31'",
                if maria { &["1"] } else { &["49"] },
            ),
            (
                "SELECT n FROM bk WHERE n IN (X'31', 7)",
                if maria { &["1"] } else { &["49"] },
            ),
            ("SELECT n FROM bk WHERE n = 0x31", &["49"]),
        ] {
            let (mut rows, _, _) = run(sql);
            rows.sort_by_key(|r| r.parse::<i64>().unwrap_or(i64::MAX));
            assert_eq!(rows, want, "{persona:?}: {sql}");
        }
    }
}

/// A scalar subquery of a hexadecimal literal is computed once and keeps
/// the literal's type: its bytes' number beside a number on both servers
/// (MySQL's `X'..'` is one too; MariaDB's is a binary string), as a
/// number column stores it. A function's result over one: a binary string
/// on MySQL, a hexadecimal literal on MariaDB (SE1312).
#[test]
fn a_scalar_subquery_of_a_hex_literal_stays_one() {
    for (persona, want) in [(Persona::MySql, "49|49|1"), (Persona::MariaDb, "49|1|49")] {
        let (rows, _, _) = run_bin(
            persona,
            "SELECT (SELECT 0x31) + 0, (SELECT X'31') + 0, (SELECT COALESCE(0x31)) + 0",
        );
        assert_eq!(rows, [want], "{persona:?}");
        let (rows, _, _) = run_bin(persona, "SELECT n FROM bk WHERE n = (SELECT 0x31)");
        assert_eq!(rows, ["49"], "{persona:?}");
    }
}

/// SE1493: a `COLLATE` clause on the constant decides how a binary key
/// column compares (`k = 'alice:1' COLLATE utf8mb4_general_ci` matches
/// `ALICE:1` on both servers), so the key's bytes are no range for it: the
/// rows are those a scan finds row by row, on both the primary key and a
/// secondary one (answers measured on MySQL 8.4.13 and MariaDB 11.8.10).
#[test]
fn an_explicit_collation_is_no_range_of_a_binary_key() {
    let vb = |name: &'static str, pk_k: bool| {
        let mut s = Spec {
            name,
            cols: if pk_k {
                vec![
                    col_nn("k", "VARBINARY(20)", ColumnType::VarBinary { bytes: 20 }),
                    col("v", "INT", ColumnType::int(false)),
                ]
            } else {
                vec![
                    col_nn("id", "INT", ColumnType::int(false)),
                    col("k", "VARBINARY(20)", ColumnType::VarBinary { bytes: 20 }),
                    col("v", "INT", ColumnType::int(false)),
                ]
            },
            pk: vec![(if pk_k { "k" } else { "id" }, None, false)],
            keys: if pk_k {
                vec![]
            } else {
                vec![("k_k", false, vec![("k", None, false)])]
            },
            rows: Vec::new(),
        };
        for (i, (k, v)) in [("ALICE:1", 1), ("alice:1", 2), ("Bob", 3)]
            .into_iter()
            .chain((0..40).map(|i| ("zz", 100 + i)))
            .enumerate()
        {
            let k = if k == "zz" {
                format!("zz{i:02}")
            } else {
                k.to_owned()
            };
            let mut row = vec![Value::bytes(k.as_bytes()), int(v)];
            if !pk_k {
                row.insert(0, int(i as i64));
            }
            s.rows.push(row);
        }
        s
    };
    let db = load_mem("d", &[vb("pk", true), vb("sk", false)]);
    for persona in [Persona::MariaDb, Persona::MySql] {
        for t in ["pk", "sk"] {
            for (cond, want) in [
                ("k = 'alice:1' COLLATE utf8mb4_general_ci", vec!["1", "2"]),
                (
                    "k IN ('alice:1' COLLATE utf8mb4_general_ci, 'x')",
                    vec!["1", "2"],
                ),
                ("k > 'B' COLLATE utf8mb4_general_ci AND v < 100", vec!["3"]),
                (
                    "k BETWEEN 'a' COLLATE utf8mb4_general_ci AND 'b'",
                    vec!["1", "2"],
                ),
                ("k LIKE 'a%' COLLATE utf8mb4_general_ci", vec!["1", "2"]),
                // Without the clause the column's bytes decide.
                ("k = 'alice:1'", vec!["2"]),
                ("k = 'alice:1' COLLATE utf8mb4_bin", vec!["2"]),
            ] {
                let sql = format!("SELECT v FROM {t} WHERE {cond} ORDER BY v");
                let out = run_ours(&db, &session(persona), &sql, None);
                let Outcome::Rows(rows) = &out.outcome else {
                    panic!("{sql}: {:?}", show(&out.outcome));
                };
                let got: Vec<String> = rows
                    .iter()
                    .map(|r| String::from_utf8_lossy(r).into_owned())
                    .collect();
                assert_eq!(got, want, "{persona:?} {sql}");
            }
        }
    }
}

/// SE1761: a per-row subquery in a branch that an `IF`, `CASE`, `IFNULL`,
/// `COALESCE`, `AND` or `OR` doesn't take isn't run, as on both servers:
/// its 1242 comes only from a row that takes the branch.
#[test]
fn a_subquery_in_a_branch_not_taken_is_not_run() {
    // Two rows for every employee: 1242 wherever it runs.
    let many = "(SELECT d.id FROM dept d WHERE d.id IN (10, 20) AND d.id <> e.id - 100)";
    let all = ["1", "2", "3", "4", "5", "6"];
    for sql in [
        format!("SELECT e.id FROM emp e WHERE IF(e.name = 'nobody', {many}, 1) = 1 ORDER BY e.id"),
        format!("SELECT e.id FROM emp e WHERE IF(e.id > 0, 1, {many}) = 1 ORDER BY e.id"),
        format!(
            "SELECT e.id FROM emp e WHERE CASE WHEN e.name = 'nobody' THEN {many} \
             WHEN e.id > 0 THEN 1 ELSE {many} END = 1 ORDER BY e.id"
        ),
        format!("SELECT e.id FROM emp e WHERE COALESCE(e.id, {many}) > 0 ORDER BY e.id"),
        format!("SELECT e.id FROM emp e WHERE IFNULL(e.id, {many}) > 0 ORDER BY e.id"),
        format!("SELECT e.id FROM emp e WHERE (e.id > 0 OR {many} = 1) ORDER BY e.id"),
        format!("SELECT e.id FROM emp e WHERE NOT (e.id < 0 AND {many} = 1) ORDER BY e.id"),
        format!("SELECT IF(e.id > 100, {many}, e.id) FROM emp e ORDER BY e.id"),
    ] {
        assert_eq!(run(&sql).0, all, "{sql}");
    }
    // A row that takes the branch still fails.
    let (code, _) = error(
        Persona::MariaDb,
        &format!("SELECT e.id FROM emp e WHERE IF(e.id = 3, {many}, 1) = 1"),
    );
    assert_eq!(code, 1242);
}

/// SE1761 and SE1762: conditions that read per-row subqueries are checked
/// in the order written, each subquery computed just before its condition,
/// so a later condition's subquery runs only on the rows the earlier ones
/// kept. With `ordered_conditions` (sessions bound by row-level security),
/// the block's other conditions written after such a condition, and its
/// inner joins' `ON` conditions, wait for it too.
#[test]
fn later_conditions_wait_for_a_subquery_condition() {
    let db = db();
    let many = "(SELECT d.id FROM dept d WHERE d.id IN (10, 20) AND d.id <> e.id - 100)";
    // Keeps employees 1 and 2 (department 10, 'eng'); the second condition
    // runs its subquery (1242) on any row outside department 10.
    let sql = format!(
        "SELECT e.id FROM emp e WHERE (e.sal > 50000 OR (SELECT d.title FROM dept d \
         WHERE d.id = e.dept) = 'eng') AND IF(e.dept = 10, 1, {many}) = 1 ORDER BY e.id"
    );
    assert_eq!(run(&sql).0, ["1", "2"]);
    // Keeps no row; MySQL refuses the JSON condition (3141) on every name.
    let ordered = Some(PlanOptions {
        ordered_conditions: true,
        ..PlanOptions::for_persona(Persona::MySql)
    });
    let sess = session(Persona::MySql);
    // (`true`: without the option the JSON condition runs first; a
    // semi-join may come first by itself.)
    for (sql, first) in [
        (
            "SELECT e.id FROM emp e WHERE (e.sal > 50000 OR (SELECT d.title FROM dept d \
             WHERE d.id = e.dept) = 'none') AND JSON_EXTRACT(e.name, '$') IS NULL",
            true,
        ),
        (
            "SELECT e.id FROM emp e JOIN dept d2 ON JSON_EXTRACT(e.name, '$') IS NULL \
             WHERE (e.sal > 50000 OR (SELECT d.title FROM dept d WHERE d.id = e.dept) = 'none')",
            true,
        ),
        (
            "SELECT e.id FROM emp e WHERE EXISTS (SELECT 1 FROM dept d WHERE d.id = e.dept \
             AND d.title = 'none') AND JSON_EXTRACT(e.name, '$') IS NULL",
            false,
        ),
    ] {
        let plain = run_ours(&db, &sess, sql, None);
        assert!(
            !first || matches!(plain.outcome, Outcome::Error(3141, _)),
            "{sql}: {:?}",
            plain.outcome
        );
        let waited = run_ours(&db, &sess, sql, ordered.clone());
        assert!(
            matches!(&waited.outcome, Outcome::Rows(r) if r.is_empty()),
            "{sql}: {:?}",
            waited.outcome
        );
    }
    // The rows and the plan shown are the same either way.
    for sql in [
        "SELECT e.id FROM emp e WHERE e.dept IN (SELECT id FROM dept WHERE title > 'a') \
         AND e.name > 'b' ORDER BY e.id",
        "SELECT e.id, d.title FROM emp e JOIN dept d ON d.id = e.dept \
         WHERE (SELECT COUNT(*) FROM emp f WHERE f.dept = e.dept) > 1 AND e.id < 6 ORDER BY e.id",
    ] {
        let a = run_ours(&db, &sess, sql, None);
        let b = run_ours(&db, &sess, sql, ordered.clone());
        assert!(common::same(&a.outcome, &b.outcome, true), "{sql}");
        assert_eq!(
            format!("{:?}", a.explain),
            format!("{:?}", b.explain),
            "{sql}"
        );
    }
}

/// SE1574: a condition written over a keyed generated column's expression
/// reads the column's key (MySQL's functional key parts, MariaDB's indexed
/// virtual columns); a cast the column would change is left alone.
#[test]
fn a_condition_over_a_keyed_generated_expression_uses_its_key() {
    let t = Spec {
        name: "g",
        cols: vec![
            col_nn("id", "INT", ColumnType::int(false)),
            text_col("name", 10, Collation::Utf8mb4GeneralCi),
            text_col("lname", 10, Collation::Utf8mb4GeneralCi),
            col("half", "INT", ColumnType::int(false)),
        ],
        pk: vec![("id", None, false)],
        keys: vec![
            ("k_l", false, vec![("lname", None, false)]),
            ("k_h", false, vec![("half", None, false)]),
        ],
        rows: (1..=40)
            .map(|i: i64| {
                let name = if i == 2 {
                    "Bob".to_owned()
                } else {
                    format!("N{i}")
                };
                vec![
                    int(i),
                    Value::str(&name),
                    Value::str(&name.to_lowercase()),
                    int(i / 2),
                ]
            })
            .collect(),
    };
    let mut def = t.def("d");
    // MariaDB stores `LOWER(name)` as `lcase(`name`)`.
    def.columns[2].generated = Some("lcase(`name`)".into());
    // An INT column of `id / 2` rounds: `id / 2 = 1` must not read it.
    def.columns[3].generated = Some("`id` / 2".into());
    let mut db = MemDb::new("d");
    db.create_table(def);
    for row in &t.rows {
        db.insert("g", row.clone()).unwrap();
    }
    let db = Arc::new(db);
    let run = |sql: &str| {
        let out = run_ours(&db, &session(Persona::MariaDb), sql, None);
        let keys: Vec<String> = out.explain.iter().filter_map(|r| r.key.clone()).collect();
        (show(&out.outcome), keys)
    };
    // The column itself uses its key; the expression now does the same.
    let (rows, keys) = run("SELECT id FROM g WHERE lname = 'bob'");
    assert_eq!(
        (rows.as_str(), keys.as_slice()),
        ("1 rows\n    2", &["k_l".to_owned()][..])
    );
    let (rows, keys) = run("SELECT id FROM g WHERE LOWER(name) = 'bob'");
    assert_eq!(rows, "1 rows\n    2");
    assert_eq!(keys, ["k_l"]);
    let (rows, keys) = run("SELECT id FROM g WHERE id / 2 = 1 ORDER BY id");
    assert_eq!(rows, "1 rows\n    2");
    assert!(keys.iter().all(|k| k != "k_h"), "{keys:?}");
}
