//! SE2653 (review21 L3): rows a build before SE2626 stored in an unsigned
//! `RANGE` table with no `MAXVALUE` partition, with a value above
//! `i64::MAX` (it placed them by their wrapped signed value; the servers
//! answer 1526). Here such a row is made by storing it under a layout with
//! `MAXVALUE`, then reading the table under the layout without it.

use super::*;
use crate::engine::partition::{Placed, condition};

const OLD: &str = "CREATE TABLE `pw` (\n  `id` int(11) NOT NULL,\n  `u` bigint(20) unsigned NOT NULL,\n  `v` int(11) DEFAULT NULL,\n  PRIMARY KEY (`id`)\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4\n PARTITION BY RANGE (`u`) (PARTITION p0 VALUES LESS THAN (10), PARTITION p1 VALUES LESS THAN (100), PARTITION p2 VALUES LESS THAN MAXVALUE)";

const NEW: &str = "CREATE TABLE `pw` (\n  `id` int(11) NOT NULL,\n  `u` bigint(20) unsigned NOT NULL,\n  `v` int(11) DEFAULT NULL,\n  PRIMARY KEY (`id`)\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4\n PARTITION BY RANGE (`u`) (PARTITION p0 VALUES LESS THAN (10), PARTITION p1 VALUES LESS THAN (100))";

/// 2^63 + 13: wrapped, -9223372036854775795 (partition p0 then).
const BIG: u64 = 9_223_372_036_854_775_821;

/// Rows 1 (u 5, p0), 2 (u 50, p1) and 3 (u = BIG: an older build's row,
/// in no partition by its value) in `pw`, read under [`NEW`].
async fn stored() -> (Engine, Fake, TempDir) {
    let (e, d) = mem();
    let mut f = Fake::new();
    f.tables.insert(
        "pw".into(),
        Arc::new(table::parse(ObjectId(40), 1, DB, OLD)),
    );
    let o = run(
        &e,
        &f,
        &format!("INSERT INTO pw VALUES (1, 5, 0), (2, 50, 0), (3, {BIG}, 0)"),
        &[],
    )
    .await
    .unwrap();
    assert_eq!(o.affected, 3);
    f.tables.insert(
        "pw".into(),
        Arc::new(table::parse(ObjectId(40), 1, DB, NEW)),
    );
    (e, f, d)
}

fn def(f: &Fake) -> Arc<table::TableDef> {
    match &*f.tables["pw"] {
        Ok(d) => Arc::clone(d),
        Err(e) => panic!("{e}"),
    }
}

/// An `UPDATE` of such a row that keeps its value succeeds, as before
/// SE2626 (it failed 1526 after it); a write of a new such value is 1526,
/// as on the servers.
#[tokio::test]
async fn an_older_builds_row_updates_in_place_and_new_values_are_1526() {
    let (e, f, _d) = stored().await;
    let o = run(&e, &f, "UPDATE pw SET v = 7 WHERE id = 3", &[])
        .await
        .unwrap_or_else(|e| panic!("an UPDATE that keeps u: {e}"));
    assert_eq!(o.affected, 1);
    let o = run(&e, &f, "SELECT v FROM pw WHERE id = 3", &[])
        .await
        .unwrap();
    assert_eq!(o.rows, vec![vec![Datum::Int(7)]]);
    let moved = format!("UPDATE pw SET u = {} WHERE id = 3", BIG + 1);
    assert_eq!(code(run(&e, &f, &moved, &[]).await), 1526, "{moved}");
    let new = format!("INSERT INTO pw VALUES (4, {}, 0)", BIG + 2);
    assert_eq!(code(run(&e, &f, &new, &[]).await), 1526, "{new}");
    assert_eq!(
        code(run(&e, &f, "UPDATE pw SET u = 6 WHERE id = 3", &[]).await),
        0,
        "moved to a value a partition takes"
    );
}

/// Such a row is where the older build placed it: `PARTITION (p0)`,
/// `DROP` / `TRUNCATE PARTITION p0` (their conditions) and the counts find
/// it there; a new layout's check (by value) doesn't take it.
#[tokio::test]
async fn an_older_builds_row_is_read_where_it_was_placed() {
    let (e, f, _d) = stored().await;
    let d = def(&f);
    let rule = d.partition.clone().expect("partitioned");
    assert!(rule.unsigned);
    let a = super::super::expr::Args {
        params: &[],
        param_bytes: &[],
        env: super::super::assign::Env::STRICT,
        now: std::sync::OnceLock::new(),
        conds: super::super::expr::Conds::default(),
    };
    let row = vec![Datum::Int(3), Datum::UInt(BIG), Datum::Int(0)];
    assert_eq!(
        rule.place(&d, &row, &a).unwrap(),
        Placed::Nowhere(BIG.to_string())
    );
    assert_eq!(rule.place_stored(&d, &row, &a).unwrap(), Placed::In(0));
    let ids = |cond: String| {
        let (e, f) = (&e, &f);
        async move {
            let o = run(
                e,
                f,
                &format!("SELECT id FROM pw WHERE {cond} ORDER BY id"),
                &[],
            )
            .await
            .unwrap_or_else(|x| panic!("{cond}: {x}"));
            o.rows
                .iter()
                .map(|r| match r[0] {
                    Datum::Int(i) => i,
                    ref x => panic!("{x:?}"),
                })
                .collect::<Vec<i64>>()
        }
    };
    let c = |which: &[usize], stored: bool| condition(&rule.spec, which, stored).unwrap();
    assert_eq!(ids(c(&[0], true)).await, [1, 3], "{}", c(&[0], true));
    assert_eq!(ids(c(&[1], true)).await, [2], "{}", c(&[1], true));
    assert_eq!(ids(c(&[0, 1], true)).await, [1, 2, 3]);
    assert_eq!(ids(c(&[0], false)).await, [1]);
    // A new layout's check (every partition, by value): row 3 is 1526.
    assert_eq!(ids(format!("NOT {}", c(&[0, 1], false))).await, [3]);
    // The counts (`information_schema.PARTITIONS.TABLE_ROWS`).
    let counts = e.partition_rows(TENANT.0, &d, 1_000).await.unwrap();
    assert_eq!(counts, Some(vec![2, 1]));
}
