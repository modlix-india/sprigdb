//! Joins Hibernate writes (SE1280, SE1282): `RIGHT JOIN` after other
//! joins, a join in parentheses as the inner side of an outer join,
//! `LATERAL` derived tables (MySQL; MariaDB has none), and
//! `ONLY_FULL_GROUP_BY`'s functional dependence through a left join's
//! `ON` equalities. Every expected answer is what mysql:8.4.13 and
//! mariadb:11.8.10 gave for the same tables.

#![allow(clippy::unwrap_used, clippy::too_many_lines)]

mod common;

use std::sync::Arc;

use common::world::int;
use common::{Outcome, Spec, col, col_nn, load_mem, run_ours, session, text_col};
use sprig_engine::keys::collation::Collation;
use sprig_engine::row::{ColumnType, Value};
use sprig_exec::Persona;
use sprig_plan::mem::MemDb;

fn rows(o: &Outcome) -> Vec<String> {
    match o {
        Outcome::Rows(r) => r
            .iter()
            .map(|l| String::from_utf8_lossy(l).into_owned())
            .collect(),
        Outcome::Error(code, msg) => vec![format!("ERROR {code}: {msg}")],
    }
}

/// `key_id INT PRIMARY KEY, val VARCHAR(5), association_key_id INT`.
fn kv(name: &'static str, data: &[(i64, &str, i64)]) -> Spec {
    Spec {
        name,
        cols: vec![
            col_nn("key_id", "INT", ColumnType::int(false)),
            text_col("val", 5, Collation::Utf8mb4Uca1400AiCi),
            col("association_key_id", "INT", ColumnType::int(false)),
        ],
        pk: vec![("key_id", None, false)],
        keys: Vec::new(),
        rows: data
            .iter()
            .map(|&(k, v, a)| vec![int(k), Value::str(v), int(a)])
            .collect(),
    }
}

fn world() -> Arc<MemDb> {
    load_mem(
        "r",
        &[
            kv("a", &[(1, "a", 1), (2, "a2", 2)]),
            kv("b", &[(1, "b", 1), (3, "b3", 3)]),
            kv("c", &[(1, "c", 1), (2, "c2", 2), (4, "c4", 4)]),
            kv(
                "d",
                &[(1, "d", 1), (2, "d2", 2), (4, "d4", 4), (5, "d5", 5)],
            ),
            Spec {
                name: "association",
                cols: vec![
                    col_nn("key_id", "INT", ColumnType::int(false)),
                    text_col("val", 5, Collation::Utf8mb4Uca1400AiCi),
                ],
                pk: vec![("key_id", None, false)],
                keys: Vec::new(),
                rows: [(1, "x"), (2, "y"), (3, "x"), (4, "z"), (5, "z")]
                    .iter()
                    .map(|&(k, v)| vec![int(k), Value::str(v)])
                    .collect(),
            },
        ],
    )
}

const FOUR: &[&str] = &[
    "1\ta\tb\tc\td",
    "2\tNULL\tNULL\tc2\td2",
    "4\tNULL\tNULL\tc4\td4",
];

#[test]
fn right_joins_after_other_joins_and_joins_in_parentheses() {
    let db = world();
    let cases: &[(&str, &[&str])] = &[
        (
            "select coalesce(a1.key_id,b1.key_id,c1.key_id,d1.key_id),a1.val,b1.val,c1.val,d1.val \
             from a a1 join b b1 on a1.key_id=b1.key_id right join c c1 on a1.key_id=c1.key_id \
             join d d1 on d1.key_id=c1.key_id order by 1",
            FOUR,
        ),
        (
            "select coalesce(a1.key_id,b1.key_id,c1.key_id,d1.key_id),a1.val,b1.val,c1.val,d1.val \
             from a a1 join association a2 on a2.key_id=a1.association_key_id join b b1 on \
             (exists(select 1 from association a3 where a1.key_id=b1.key_id and a2.val=a3.val \
             and a3.key_id=b1.association_key_id)) right join c c1 on (exists(select 1 from \
             association a4 where a1.key_id=c1.key_id and a2.val=a4.val and \
             a4.key_id=c1.association_key_id)) join association a5 on \
             a5.key_id=c1.association_key_id join d d1 on (exists(select 1 from association a6 \
             where d1.key_id=c1.key_id and a6.val=a5.val and a6.key_id=d1.association_key_id)) \
             order by 1",
            // A subquery that reads both sides in a left join's ON (the
            // turned-round RIGHT JOIN's): the inner side as a lateral
            // derived table (SE1346).
            FOUR,
        ),
        (
            "select coalesce(a1.key_id,b1.key_id,c1.key_id,d1.key_id),a1.val,b1.val,c1.val,d1.val \
             from a a1 join association a2 on a2.key_id=a1.association_key_id join (b b1 join \
             association a3 on a3.key_id=b1.association_key_id) on a1.key_id=b1.key_id and \
             a2.val=a3.val right join (c c1 join association a4 on \
             a4.key_id=c1.association_key_id) on c1.key_id=a1.key_id and a2.val=a4.val join (d d1 \
             join association a5 on a5.key_id=d1.association_key_id) on d1.key_id=c1.key_id and \
             a5.val=a4.val order by 1",
            FOUR,
        ),
        (
            "select a.val, b.val, c.val from a right join b on a.key_id=b.key_id right join c \
             on b.key_id=c.key_id order by c.key_id",
            &["a\tb\tc", "NULL\tNULL\tc2", "NULL\tNULL\tc4"],
        ),
        (
            "select a.val, b.val, c.val, d.val from a join b on a.key_id=b.key_id right join c \
             on a.key_id=c.key_id left join d on d.key_id = b.key_id order by c.key_id",
            &["a\tb\tc\td", "NULL\tNULL\tc2\tNULL", "NULL\tNULL\tc4\tNULL"],
        ),
        // `*` shows the columns as written.
        (
            "select * from a a1 join b b1 on a1.key_id=b1.key_id right join c c1 on \
             a1.key_id=c1.key_id order by c1.key_id",
            &[
                "1\ta\t1\t1\tb\t1\t1\tc\t1",
                "NULL\tNULL\tNULL\tNULL\tNULL\tNULL\t2\tc2\t2",
                "NULL\tNULL\tNULL\tNULL\tNULL\tNULL\t4\tc4\t4",
            ],
        ),
        // USING inside the turned-round side: the merged column once
        // (SE1347).
        (
            "select * from a join b using (key_id) right join c using (key_id) order by key_id",
            &[
                "1\tc\t1\ta\t1\tb\t1",
                "2\tc2\t2\tNULL\tNULL\tNULL\tNULL",
                "4\tc4\t4\tNULL\tNULL\tNULL\tNULL",
            ],
        ),
        (
            "select a.val, b.val, c.val from a join b using (key_id) right join c using (key_id) \
             order by c.key_id",
            &["a\tb\tc", "NULL\tNULL\tc2", "NULL\tNULL\tc4"],
        ),
        (
            "select * from d p left join (a join b using (key_id)) on p.key_id = a.key_id \
             order by p.key_id",
            &[
                "1\td\t1\t1\ta\t1\tb\t1",
                "2\td2\t2\tNULL\tNULL\tNULL\tNULL\tNULL",
                "4\td4\t4\tNULL\tNULL\tNULL\tNULL\tNULL",
                "5\td5\t5\tNULL\tNULL\tNULL\tNULL\tNULL",
            ],
        ),
        // Subqueries in a left join's ON that read its rows (SE1346).
        (
            "select p.key_id, q.val from d p left join a q on q.key_id = p.key_id and exists \
             (select 1 from association s where s.key_id = q.association_key_id and s.val = \
             (select val from association where key_id = p.key_id)) order by p.key_id",
            &["1\ta", "2\ta2", "4\tNULL", "5\tNULL"],
        ),
        (
            "select p.key_id, q.val from d p left join a q on q.key_id = (select max(key_id) \
             from a where key_id <= p.key_id) order by p.key_id",
            &["1\ta", "2\ta2", "4\ta2", "5\ta2"],
        ),
        (
            "select * from d p left join a q on q.key_id = p.key_id and q.val in (select val \
             from a z where z.key_id = p.key_id) order by p.key_id",
            &[
                "1\td\t1\t1\ta\t1",
                "2\td2\t2\t2\ta2\t2",
                "4\td4\t4\tNULL\tNULL\tNULL",
                "5\td5\t5\tNULL\tNULL\tNULL",
            ],
        ),
        (
            "select p.val, q.val from d p left join (a q join association s on \
             s.key_id=q.association_key_id) on p.key_id=q.key_id and s.val='x' order by p.key_id",
            &["d\ta", "d2\tNULL", "d4\tNULL", "d5\tNULL"],
        ),
        (
            "select * from d p left join (a q join association s on \
             s.key_id=q.association_key_id) on p.key_id=q.key_id order by p.key_id",
            &[
                "1\td\t1\t1\ta\t1\t1\tx",
                "2\td2\t2\t2\ta2\t2\t2\ty",
                "4\td4\t4\tNULL\tNULL\tNULL\tNULL\tNULL",
                "5\td5\t5\tNULL\tNULL\tNULL\tNULL\tNULL",
            ],
        ),
        (
            "select q.* from d p left join (a q join association s on \
             s.key_id=q.association_key_id) on p.key_id=q.key_id order by p.key_id",
            &[
                "1\ta\t1",
                "2\ta2\t2",
                "NULL\tNULL\tNULL",
                "NULL\tNULL\tNULL",
            ],
        ),
        (
            "select count(*) from d p left join (a q join b q on 1) on 1",
            &["ERROR 1066: Not unique table/alias: 'q'"],
        ),
    ];
    for persona in [Persona::MySql, Persona::MariaDb] {
        let s = session(persona);
        for (sql, want) in cases {
            let got = rows(&run_ours(&db, &s, sql, None).outcome);
            assert_eq!(got, *want, "{persona:?}: {sql}");
        }
    }
}

fn prim() -> Arc<MemDb> {
    load_mem(
        "j",
        &[
            Spec {
                name: "t_secondary",
                cols: vec![
                    col_nn("id", "INT", ColumnType::int(false)),
                    text_col("name", 255, Collation::Utf8mb4Uca1400AiCi),
                ],
                pk: vec![("id", None, false)],
                keys: Vec::new(),
                rows: vec![vec![int(1), Value::str("a")], vec![int(2), Value::str("b")]],
            },
            Spec {
                name: "t_primary",
                cols: vec![
                    col_nn("id", "INT", ColumnType::int(false)),
                    col("secondary_id", "INT", ColumnType::int(false)),
                ],
                pk: vec![("id", None, false)],
                keys: Vec::new(),
                rows: vec![vec![int(1), int(1)], vec![int(2), int(2)]],
            },
        ],
    )
}

#[test]
fn lateral_derived_tables_read_the_items_before_them() {
    let db = prim();
    let cases: &[(&str, &[&str])] = &[
        (
            "select p1_0.id,derived1_0.name from t_primary p1_0 join lateral (select s1_0.name \
             from t_secondary s1_0 where s1_0.id=p1_0.secondary_id) derived1_0(name) on 1 order \
             by 1,2",
            &["1\ta", "2\tb"],
        ),
        (
            "select p1_0.id,d.name from t_primary p1_0 left join lateral (select s1_0.name from \
             t_secondary s1_0 where s1_0.id=p1_0.secondary_id and s1_0.id > 1) d(name) on 1 \
             order by 1,2",
            &["1\tNULL", "2\tb"],
        ),
        (
            "select p1_0.id, d.n, d.c from t_primary p1_0, lateral (select s.name as n, count(*) \
             as c from t_secondary s where s.id <= p1_0.id group by s.name) d order by 1,2",
            &["1\ta\t1", "2\ta\t1", "2\tb\t1"],
        ),
        (
            "select p1_0.id, d.c from t_primary p1_0 join lateral (select count(*) c from \
             t_secondary) d on true order by 1",
            &["1\t2", "2\t2"],
        ),
        (
            "select p.id, d.name, e.x from t_primary p join lateral (select s.name from \
             t_secondary s where s.id = p.secondary_id) d on 1 join lateral (select \
             concat(d.name, p.id) x) e on 1 order by 1",
            &["1\ta\ta1", "2\tb\tb2"],
        ),
        (
            "select corrSub1_0.id from (select 1 from t_primary eob1_0) sub1_0(id) left join \
             lateral (select 1 from t_primary eob2_0 where eob2_0.id=sub1_0.id) corrSub1_0(id) \
             on 1",
            &["1", "1"],
        ),
        (
            "select corrSub1_0.id from t_primary eob1_0 left join (select 1 from t_primary \
             eob2_0) sub1_0(id) on 1 left join lateral (select 1 from t_primary eob3_0 where \
             eob3_0.id=sub1_0.id) corrSub1_0(id) on 1",
            &["1", "1", "1", "1"],
        ),
        (
            "with mycte (id) as (select 1 from t_primary eob1_0) select corrSub1_0.id from mycte \
             sub1_0 left join lateral (select 1 from t_primary eob2_0 where \
             eob2_0.id=sub1_0.id) corrSub1_0(id) on 1",
            &["1", "1"],
        ),
        (
            "select p.id from t_primary p right join lateral (select s.name from t_secondary s \
             where s.id = p.secondary_id) d on 1",
            &["ERROR 1054: Unknown column 'p.secondary_id' in 'where clause'"],
        ),
    ];
    let s = session(Persona::MySql);
    for (sql, want) in cases {
        let got = rows(&run_ours(&db, &s, sql, None).outcome);
        assert_eq!(got, *want, "{sql}");
    }
    // MariaDB has no LATERAL: a syntax error.
    let s = session(Persona::MariaDb);
    let got = rows(&run_ours(&db, &s, cases[0].0, None).outcome);
    assert!(got[0].starts_with("ERROR 1064: "), "{got:?}");
}

#[test]
fn a_left_joins_on_equalities_decide_its_columns() {
    // Hibernate's JOINED inheritance query: the children are left-joined
    // on their primary keys, which the grouped parent key decides.
    let pk = |name: &'static str, extra: &'static str| Spec {
        name,
        cols: vec![
            col_nn("id", "BIGINT", ColumnType::int(false)),
            col(extra, "INT", ColumnType::int(false)),
        ],
        pk: vec![("id", None, false)],
        keys: Vec::new(),
        rows: vec![vec![int(1), Value::Null]],
    };
    let db = load_mem(
        "g",
        &[
            pk("JoinedParent", "name"),
            pk("JoinedChildOne", "child_one_col"),
            pk("JoinedChildTwo", "child_two_col"),
            Spec {
                name: "MyEntity",
                cols: vec![
                    col_nn("id", "BIGINT", ColumnType::int(false)),
                    col("amount", "INT", ColumnType::int(false)),
                    col("joined_parent_id", "BIGINT", ColumnType::int(false)),
                ],
                pk: vec![("id", None, false)],
                keys: Vec::new(),
                rows: vec![vec![int(1), int(1), int(1)], vec![int(2), int(2), int(1)]],
            },
        ],
    );
    let sql = "select sum(me1_0.amount),jp1_0.id,case when jp1_1.id is not null then 1 when \
               jp1_2.id is not null then 2 when jp1_0.id is not null then 0 end,jp1_0.name,\
               jp1_1.child_one_col,jp1_2.child_two_col from MyEntity me1_0 join JoinedParent \
               jp1_0 on jp1_0.id=me1_0.joined_parent_id left join JoinedChildOne jp1_1 on \
               jp1_0.id=jp1_1.id left join JoinedChildTwo jp1_2 on jp1_0.id=jp1_2.id group by \
               jp1_0.id order by jp1_0.id";
    for persona in [Persona::MySql, Persona::MariaDb] {
        let s = session(persona);
        let got = rows(&run_ours(&db, &s, sql, None).outcome);
        assert_eq!(got, ["3\t1\t1\tNULL\tNULL\tNULL"], "{persona:?}");
    }
    // A column the ON condition makes equal on the inner side only decides
    // that side: the outer side's column is still loose.
    let s = session(Persona::MySql);
    let got = rows(
        &run_ours(
            &db,
            &s,
            "select me.amount from JoinedParent p left join MyEntity me on \
             me.joined_parent_id = p.id and me.id = p.id group by me.id",
            None,
        )
        .outcome,
    );
    assert_eq!(got, ["1"]);
    let got = rows(
        &run_ours(
            &db,
            &s,
            "select p.name from JoinedParent p left join MyEntity me on me.id = p.id group by \
             me.id",
            None,
        )
        .outcome,
    );
    assert!(got[0].starts_with("ERROR 1055: "), "{got:?}");
    // Equal to a grouped column in WHERE or an inner join's ON, or to a
    // constant, or reached through a key and a left join's ON: decided.
    let decided: &[(&str, &[&str])] = &[
        (
            "select me.amount from MyEntity me join JoinedParent p where me.id = p.id group by p.id",
            &["1"],
        ),
        (
            "select me.amount from MyEntity me join JoinedParent p on me.id = p.id group by p.id",
            &["1"],
        ),
        (
            "select me.amount, p.name from MyEntity me left join JoinedParent p on \
             me.joined_parent_id = p.id group by me.id order by me.id",
            &["1\tNULL", "2\tNULL"],
        ),
        (
            "select p.name from MyEntity me left join JoinedParent p on me.joined_parent_id = \
             p.id group by me.joined_parent_id",
            &["NULL"],
        ),
        (
            "select me.amount from MyEntity me where me.id = 1 group by me.joined_parent_id",
            &["1"],
        ),
    ];
    for (sql, want) in decided {
        let got = rows(&run_ours(&db, &s, sql, None).outcome);
        assert_eq!(got, *want, "{sql}");
    }
}

/// `HAVING` reads a select-list alias before a column of the same name
/// (SE1341); a per-row subquery in a grouped select list reading grouped
/// columns, and one in `ORDER BY` (SE1344).
#[test]
fn having_aliases_and_subqueries_in_grouped_and_ordered_queries() {
    let db = world();
    let cases: &[(&str, &[&str])] = &[
        (
            "select key_id, case when val = 'a' then 'x' else 'y' end as val from a \
             having val in ('x')",
            &["1\tx"],
        ),
        (
            "select c1.key_id, (select count(*) from association s where \
             s.key_id = c1.key_id) from c c1 group by c1.key_id order by c1.key_id",
            &["1\t1", "2\t1", "4\t1"],
        ),
        (
            "select d1.key_id from d d1 order by (select count(*) from a where \
             a.key_id <= d1.key_id) desc, d1.key_id",
            &["2", "4", "5", "1"],
        ),
    ];
    for persona in [Persona::MySql, Persona::MariaDb] {
        let s = session(persona);
        for (sql, want) in cases {
            let got = rows(&run_ours(&db, &s, sql, None).outcome);
            assert_eq!(got, *want, "{persona:?}: {sql}");
        }
    }
}
