//! A column type change under a validation and an after-commit trigger
//! that read the column. On SprigDB's storage engine a validation runs in
//! the write path, on each row as written, and an after-commit trigger
//! reads each committed change from the node's change log, so neither holds
//! code compiled for the column's old type (docs/sql/logic.md, "CREATE
//! VALIDATION"; the recompile of "Changing columns under compiled code" is
//! the earlier MariaDB layout's, as are a validation's `BEFORE` triggers
//! and `CHECK` constraint).
//!
//! A writer inserts rows the whole time `ALTER TABLE sales MODIFY qty
//! DOUBLE` runs: `-0.4` (an integer column stores 0, which passes; a
//! `DOUBLE` stores -0.4, which the validation refuses) and `2.5` (stored 3,
//! then 2.5). No row may end up negative, the validation refuses `-0.4`
//! right after the change, and the after-commit trigger's copy of every row
//! must equal the row. A validated table holds no constraint of the
//! validation, before or after its column changes. A change that fails (a
//! value out of `INT`'s range) leaves the column and the logic working.
//!
//! Run by `tools/live/run.sh gateway`, or by hand:
//!
//! ```sh
//! export SPRIG_TEST_LCC_GATEWAY=127.0.0.1:48306
//! export SPRIG_TEST_LCC_USER=sf13t.app SPRIG_TEST_LCC_PASSWORD=sprig-dev-app
//! cargo test -p sprig-gateway --test logic_column_change_live -- --ignored --nocapture
//! ```
//!
//! Needs a worker (after-commit triggers run there). Works in the database
//! `lcc_live`, dropped afterwards.
//!
//! A second test (`lcc_stress`) counts an after-commit trigger's runs while
//! writers insert and update the whole time the column is retyped six
//! times (each change copies every row into a new generation): every
//! committed insert and update runs exactly once (SE1780: the changes
//! committed just before a copy and read after it were lost).

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::too_many_lines,
    // `c`, `r`, `n`, `w`, `t`: the session, a result, its notes, the writer
    // task and a timer, as the other live tests name them.
    clippy::many_single_char_names,
    missing_docs
)]

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use mysql_async::prelude::Queryable;
use mysql_async::{Conn, OptsBuilder, SslOpts};

const DB: &str = "lcc_live";

async fn connect() -> Option<Conn> {
    let addr = std::env::var("SPRIG_TEST_LCC_GATEWAY").ok()?;
    let (host, port) = addr.rsplit_once(':').unwrap();
    let opts = OptsBuilder::default()
        .ip_or_hostname(host)
        .tcp_port(port.parse().unwrap())
        .user(Some(
            std::env::var("SPRIG_TEST_LCC_USER").unwrap_or_else(|_| "sf13t.app".into()),
        ))
        .pass(Some(
            std::env::var("SPRIG_TEST_LCC_PASSWORD").unwrap_or_else(|_| "sprig-dev-app".into()),
        ))
        .db_name(Some(DB))
        .ssl_opts(Some(
            SslOpts::default().with_danger_accept_invalid_certs(true),
        ));
    Some(Conn::new(opts).await.unwrap())
}

type Rows = Vec<Vec<Option<String>>>;

async fn sql(c: &mut Conn, q: &str) -> Result<Rows, (u16, String)> {
    match c.query::<mysql_async::Row, _>(q).await {
        Ok(rows) => Ok(rows
            .into_iter()
            .map(|r| {
                r.unwrap()
                    .into_iter()
                    .map(|v| match v {
                        mysql_async::Value::NULL => None,
                        mysql_async::Value::Bytes(b) => Some(String::from_utf8_lossy(&b).into()),
                        other => Some(other.as_sql(true)),
                    })
                    .collect()
            })
            .collect()),
        Err(mysql_async::Error::Server(e)) => Err((e.code, e.message)),
        Err(e) => panic!("{q}: {e}"),
    }
}

async fn must(c: &mut Conn, q: &str) -> Rows {
    sql(c, q).await.unwrap_or_else(|e| panic!("{q}: {e:?}"))
}

async fn notes(c: &mut Conn) -> String {
    must(c, "SHOW WARNINGS")
        .await
        .into_iter()
        .filter_map(|r| r.get(2).cloned().flatten())
        .collect::<Vec<_>>()
        .join("; ")
}

async fn one(c: &mut Conn, q: &str) -> String {
    must(c, q)
        .await
        .first()
        .and_then(|r| r.first().cloned().flatten())
        .unwrap_or_default()
}

struct Checks {
    n: usize,
    failed: Vec<String>,
}

impl Checks {
    fn ok(&mut self, what: &str, cond: bool, detail: impl FnOnce() -> String) {
        self.n += 1;
        if cond {
            eprintln!("ok   {what}");
        } else {
            let d = detail();
            eprintln!("FAIL {what}: {d}");
            self.failed.push(format!("{what}: {d}"));
        }
    }
}

/// Inserts rows into `sales` until `stop`, from id `first`: `-0.4` and
/// `2.5` in turn. The (id, value, accepted) of each.
async fn writer(mut c: Conn, first: i64, stop: Arc<AtomicBool>) -> Vec<(i64, &'static str, bool)> {
    let mut out = Vec::new();
    let mut id = first;
    while !stop.load(Ordering::Relaxed) {
        let v = if id % 2 == 0 { "-0.4" } else { "2.5" };
        let r = c
            .query_drop(format!("INSERT INTO sales (id, qty) VALUES ({id}, {v})"))
            .await;
        out.push((id, v, r.is_ok()));
        id += 1;
        tokio::time::sleep(Duration::from_millis(3)).await;
    }
    let _ = c.disconnect().await;
    out
}

#[ignore = "live: needs SPRIG_TEST_LCC_GATEWAY; tools/live/README.md"]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_column_change_under_logic_keeps_its_rules() {
    let Some(mut setup) = ({
        // The database first, from a session without it.
        let Ok(addr) = std::env::var("SPRIG_TEST_LCC_GATEWAY") else {
            eprintln!("skipped: set SPRIG_TEST_LCC_GATEWAY");
            panic!("live test run without its environment: see tools/live/README.md");
        };
        let (host, port) = addr.rsplit_once(':').unwrap();
        let opts = OptsBuilder::default()
            .ip_or_hostname(host)
            .tcp_port(port.parse().unwrap())
            .user(Some(
                std::env::var("SPRIG_TEST_LCC_USER").unwrap_or_else(|_| "sf13t.app".into()),
            ))
            .pass(Some(
                std::env::var("SPRIG_TEST_LCC_PASSWORD").unwrap_or_else(|_| "sprig-dev-app".into()),
            ))
            .ssl_opts(Some(
                SslOpts::default().with_danger_accept_invalid_certs(true),
            ));
        Some(Conn::new(opts).await.unwrap())
    }) else {
        return;
    };
    must(&mut setup, &format!("DROP DATABASE IF EXISTS {DB}")).await;
    must(&mut setup, &format!("CREATE DATABASE {DB}")).await;
    drop(setup);
    let mut c = connect().await.unwrap();
    let mut ck = Checks {
        n: 0,
        failed: Vec::new(),
    };
    for q in [
        "CREATE TABLE sales (id INT PRIMARY KEY, qty BIGINT NOT NULL)",
        "CREATE TABLE copies (id INT PRIMARY KEY, qty DOUBLE NOT NULL)",
        "CREATE TABLE chk (id INT PRIMARY KEY, qty BIGINT NOT NULL)",
    ] {
        must(&mut c, q).await;
    }
    // A message built from the value.
    let r = sql(
        &mut c,
        "CREATE VALIDATION no_neg ON sales FOR INSERT, UPDATE LANGUAGE javascript AS $$
export default function (row) {
  if (row.qty < 0) sprig.reject('negative ' + row.qty);
}
$$",
    )
    .await;
    let n = notes(&mut c).await;
    ck.ok(
        "a validation checked before each row is written",
        r.is_ok() && n.contains("checked before each row is written"),
        || format!("{r:?} {n}"),
    );
    let r = sql(
        &mut c,
        "CREATE TRIGGER copy_qty AFTER COMMIT ON sales FOR INSERT LANGUAGE javascript AS $$
export default function (row) {
  db.exec('INSERT INTO copies (id, qty) VALUES (?, ?)', [row.id, row.qty]);
}
$$",
    )
    .await;
    ck.ok(
        "an after-commit trigger copying each row",
        r.is_ok(),
        || format!("{r:?}"),
    );
    let r = sql(
        &mut c,
        "CREATE VALIDATION chk_pos ON chk FOR INSERT, UPDATE LANGUAGE javascript AS $$
export default function (row) {
  if (row.qty < 0) sprig.reject('negative');
}
$$",
    )
    .await;
    let n = notes(&mut c).await;
    ck.ok(
        "a second validation, with a fixed message",
        r.is_ok() && n.contains("checked before each row is written"),
        || format!("{r:?} {n}"),
    );
    tokio::time::sleep(Duration::from_secs(3)).await;
    let r = sql(&mut c, "INSERT INTO sales VALUES (1, 5)").await;
    ck.ok("a row the validation passes", r.is_ok(), || {
        format!("{r:?}")
    });
    let r = sql(&mut c, "INSERT INTO sales VALUES (2, -1)").await;
    ck.ok(
        "a row it refuses (39863)",
        matches!(&r, Err((39863, _))),
        || format!("{r:?}"),
    );

    // The change, with a writer the whole time.
    let stop = Arc::new(AtomicBool::new(false));
    let w = tokio::spawn(writer(connect().await.unwrap(), 1000, Arc::clone(&stop)));
    tokio::time::sleep(Duration::from_millis(800)).await;
    let t0 = Instant::now();
    let r = sql(&mut c, "ALTER TABLE sales MODIFY qty DOUBLE NOT NULL").await;
    let took = t0.elapsed();
    let n = notes(&mut c).await;
    tokio::time::sleep(Duration::from_secs(4)).await;
    stop.store(true, Ordering::Relaxed);
    let written = w.await.unwrap();
    eprintln!(
        "     ALTER took {} ms; the writer made {} inserts ({} accepted)",
        took.as_millis(),
        written.len(),
        written.iter().filter(|x| x.2).count()
    );
    // Nothing to recompile on the engine: the change just runs.
    ck.ok(
        "the change runs under the validation and the trigger",
        r.is_ok(),
        || format!("{r:?} {n}"),
    );
    let neg = one(&mut c, "SELECT COUNT(*) FROM sales WHERE qty < 0").await;
    ck.ok(
        "LEAK: no row the validation refuses was written while the change ran",
        neg == "0",
        || {
            format!(
                "{neg} negative rows: {:?}",
                written.iter().filter(|x| x.1 == "-0.4" && x.2).count()
            )
        },
    );
    let refused_after = written
        .iter()
        .rev()
        .take(20)
        .filter(|x| x.1 == "-0.4")
        .all(|x| !x.2);
    ck.ok(
        "after the change the validation refuses -0.4",
        refused_after,
        || format!("{:?}", written.iter().rev().take(20).collect::<Vec<_>>()),
    );
    // Every copy as its row.
    let total = one(&mut c, "SELECT COUNT(*) FROM sales WHERE id >= 1000").await;
    let t = Instant::now();
    while t.elapsed() < Duration::from_secs(60)
        && one(&mut c, "SELECT COUNT(*) FROM copies WHERE id >= 1000").await != total
    {
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
    let copied = one(&mut c, "SELECT COUNT(*) FROM copies WHERE id >= 1000").await;
    let wrong = must(
        &mut c,
        "SELECT s.id, s.qty, c.qty FROM sales s JOIN copies c ON c.id = s.id WHERE s.qty <> c.qty \
         ORDER BY s.id LIMIT 10",
    )
    .await;
    let exact = one(
        &mut c,
        "SELECT COUNT(*) FROM copies c JOIN sales s ON s.id = c.id WHERE c.qty = 2.5",
    )
    .await;
    let missing = must(
        &mut c,
        "SELECT s.id, s.qty FROM sales s LEFT JOIN copies c ON c.id = s.id \
         WHERE s.id >= 1000 AND c.id IS NULL ORDER BY s.id",
    )
    .await;
    ck.ok(
        "the trigger copied every row written around the change",
        copied == total,
        || format!("{copied} of {total}; not copied (id, qty): {missing:?}"),
    );
    ck.ok(
        "every copy equals its row (no value rounded by the old version)",
        wrong.is_empty(),
        || format!("{wrong:?}"),
    );
    ck.ok(
        "rows written after the change were copied as 2.5",
        exact.parse::<u64>().unwrap_or(0) > 0,
        || exact.clone(),
    );

    // The second validation's column: the change runs, and the table holds
    // no constraint of it (the validation is in the write path).
    let r = sql(&mut c, "ALTER TABLE chk MODIFY qty DOUBLE NOT NULL").await;
    let n = notes(&mut c).await;
    ck.ok(
        "a column change under the second validation runs",
        r.is_ok(),
        || format!("{r:?} {n}"),
    );
    let create = must(&mut c, "SHOW CREATE TABLE chk").await;
    let text = create
        .first()
        .and_then(|r| r.get(1).cloned().flatten())
        .unwrap_or_default();
    ck.ok(
        "the table holds no constraint of the validation",
        text.contains("`qty` double") && !text.contains("CONSTRAINT `sprig_lc"),
        || text.clone(),
    );
    let r = sql(&mut c, "INSERT INTO chk VALUES (10, -0.4)").await;
    ck.ok(
        "the validation refuses -0.4 in the retyped column (39863)",
        matches!(&r, Err((39863, _))),
        || format!("{r:?}"),
    );
    let r = sql(&mut c, "INSERT INTO chk VALUES (11, 0.4)").await;
    ck.ok("and accepts 0.4", r.is_ok(), || format!("{r:?}"));

    // A change that fails: nothing changes, the old versions work.
    must(&mut c, "INSERT INTO sales VALUES (3, 10000000000)").await;
    let r = sql(&mut c, "ALTER TABLE sales MODIFY qty INT NOT NULL").await;
    ck.ok("a change the rows refuse fails", r.is_err(), || {
        format!("{r:?}")
    });
    let ty = one(
        &mut c,
        &format!(
            "SELECT DATA_TYPE FROM information_schema.COLUMNS WHERE TABLE_SCHEMA = '{DB}' \
             AND TABLE_NAME = 'sales' AND COLUMN_NAME = 'qty'"
        ),
    )
    .await;
    ck.ok("the column keeps its type", ty == "double", || ty.clone());
    let r = sql(&mut c, "INSERT INTO sales VALUES (4, -0.25)").await;
    ck.ok(
        "the validation still refuses -0.25",
        matches!(&r, Err((39863, m)) if m.contains("-0.25")),
        || format!("{r:?}"),
    );
    must(&mut c, "INSERT INTO sales VALUES (5, 7.25)").await;
    let t = Instant::now();
    let mut got = String::new();
    while t.elapsed() < Duration::from_secs(30) {
        got = one(&mut c, "SELECT qty FROM copies WHERE id = 5").await;
        if !got.is_empty() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(400)).await;
    }
    ck.ok(
        "the trigger still copies exactly (7.25)",
        got == "7.25",
        || got.clone(),
    );

    let _ = sql(&mut c, "DROP TRIGGER copy_qty").await;
    let _ = sql(&mut c, "DROP VALIDATION no_neg").await;
    let _ = sql(&mut c, "DROP VALIDATION chk_pos").await;
    let _ = sql(&mut c, &format!("DROP DATABASE IF EXISTS {DB}")).await;
    println!(
        "column change under logic: {} checks, {} failed",
        ck.n,
        ck.failed.len()
    );
    assert!(ck.failed.is_empty(), "{:#?}", ck.failed);
}

/// Inserts `(id, id)` into `s` from id `first` until `stop`, and every
/// fourth row updates the row before it. The ids inserted and updated.
async fn counted_writer(mut c: Conn, first: i64, stop: Arc<AtomicBool>) -> (Vec<i64>, Vec<i64>) {
    let (mut ins, mut upd) = (Vec::new(), Vec::new());
    let mut id = first;
    while !stop.load(Ordering::Relaxed) {
        if c.query_drop(format!("INSERT INTO s (id, qty) VALUES ({id}, {id})"))
            .await
            .is_ok()
        {
            ins.push(id);
        }
        if id % 4 == 0 && ins.contains(&(id - 1)) {
            let r = c
                .query_drop(format!("UPDATE s SET qty = qty + 1 WHERE id = {}", id - 1))
                .await;
            if r.is_ok() && c.affected_rows() == 1 {
                upd.push(id - 1);
            }
        }
        id += 1;
        tokio::time::sleep(Duration::from_millis(2)).await;
    }
    let _ = c.disconnect().await;
    (ins, upd)
}

async fn connect_to(db: Option<&str>) -> Option<Conn> {
    let addr = std::env::var("SPRIG_TEST_LCC_GATEWAY").ok()?;
    let (host, port) = addr.rsplit_once(':').unwrap();
    let opts = OptsBuilder::default()
        .ip_or_hostname(host)
        .tcp_port(port.parse().unwrap())
        .user(Some(
            std::env::var("SPRIG_TEST_LCC_USER").unwrap_or_else(|_| "sf13t.app".into()),
        ))
        .pass(Some(
            std::env::var("SPRIG_TEST_LCC_PASSWORD").unwrap_or_else(|_| "sprig-dev-app".into()),
        ))
        .db_name(db)
        .ssl_opts(Some(
            SslOpts::default().with_danger_accept_invalid_certs(true),
        ));
    Some(Conn::new(opts).await.unwrap())
}

#[ignore = "live: needs SPRIG_TEST_LCC_GATEWAY; tools/live/README.md"]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn every_committed_row_runs_its_after_commit_trigger_once_across_retypes() {
    const SDB: &str = "lcc_stress";
    let Some(mut setup) = connect_to(None).await else {
        panic!("live test run without its environment: see tools/live/README.md");
    };
    must(&mut setup, &format!("DROP DATABASE IF EXISTS {SDB}")).await;
    must(&mut setup, &format!("CREATE DATABASE {SDB}")).await;
    drop(setup);
    let mut c = connect_to(Some(SDB)).await.unwrap();
    let mut ck = Checks {
        n: 0,
        failed: Vec::new(),
    };
    must(
        &mut c,
        "CREATE TABLE s (id INT PRIMARY KEY, qty BIGINT NOT NULL)",
    )
    .await;
    must(
        &mut c,
        "CREATE TABLE runs (n INT AUTO_INCREMENT PRIMARY KEY, rid INT NOT NULL, op VARCHAR(10) NOT NULL)",
    )
    .await;
    must(
        &mut c,
        "CREATE TRIGGER count_runs AFTER COMMIT ON s FOR INSERT, UPDATE LANGUAGE javascript AS $$
export default function (row, old, op) {
  db.exec('INSERT INTO runs (rid, op) VALUES (?, ?)', [row.id, op]);
}
$$",
    )
    .await;
    tokio::time::sleep(Duration::from_secs(3)).await;

    // Two writers the whole time; the column retyped six times, each a
    // copy of every row (another type family each time).
    let stop = Arc::new(AtomicBool::new(false));
    let mut ws = Vec::new();
    for k in 1..=2 {
        ws.push(tokio::spawn(counted_writer(
            connect_to(Some(SDB)).await.unwrap(),
            k * 100_000,
            Arc::clone(&stop),
        )));
    }
    tokio::time::sleep(Duration::from_millis(500)).await;
    let mut altered = Vec::new();
    for ty in [
        "DOUBLE",
        "DECIMAL(30,4)",
        "VARCHAR(40)",
        "BIGINT",
        "DOUBLE",
        "BIGINT",
    ] {
        let r = sql(&mut c, &format!("ALTER TABLE s MODIFY qty {ty} NOT NULL")).await;
        altered.push((ty, r.map(|_| ())));
        tokio::time::sleep(Duration::from_millis(400)).await;
    }
    tokio::time::sleep(Duration::from_millis(500)).await;
    stop.store(true, Ordering::Relaxed);
    let (mut ins, mut upd) = (Vec::new(), Vec::new());
    for w in ws {
        let (i, u) = w.await.unwrap();
        ins.extend(i);
        upd.extend(u);
    }
    eprintln!(
        "     {} inserts and {} updates committed around 6 retypes",
        ins.len(),
        upd.len()
    );
    ck.ok(
        "every retype ran under the writers and the trigger",
        altered.iter().all(|(_, r)| r.is_ok()),
        || format!("{altered:?}"),
    );
    let gen_copies = one(&mut c, "SELECT COUNT(*) FROM s").await;
    ck.ok(
        "the table holds every row inserted",
        gen_copies == ins.len().to_string(),
        || format!("{gen_copies} of {}", ins.len()),
    );

    // Every run in, or 180 s.
    let want = ins.len() + upd.len();
    let t = Instant::now();
    let mut got = 0usize;
    while t.elapsed() < Duration::from_secs(180) {
        got = one(&mut c, "SELECT COUNT(*) FROM runs")
            .await
            .parse()
            .unwrap_or(0);
        if got >= want {
            // A moment more: a run beyond the expected count would show.
            tokio::time::sleep(Duration::from_secs(2)).await;
            got = one(&mut c, "SELECT COUNT(*) FROM runs")
                .await
                .parse()
                .unwrap_or(0);
            break;
        }
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
    eprintln!(
        "     {got} runs of {want} after {} ms",
        t.elapsed().as_millis()
    );
    let mut ran = Vec::new();
    for op in ["insert", "update"] {
        let ids: Vec<i64> = must(
            &mut c,
            &format!("SELECT rid FROM runs WHERE op = '{op}' ORDER BY rid"),
        )
        .await
        .into_iter()
        .filter_map(|r| r.first().cloned().flatten()?.parse().ok())
        .collect();
        ran.push(ids);
    }
    let (ins_runs, upd_runs) = (&ran[0], &ran[1]);
    let missing = |all: &[i64], runs: &[i64]| -> Vec<i64> {
        all.iter().filter(|x| !runs.contains(x)).copied().collect()
    };
    let twice = |runs: &[i64]| -> Vec<i64> {
        let mut v: Vec<i64> = runs
            .windows(2)
            .filter(|w| w[0] == w[1])
            .map(|w| w[0])
            .collect();
        v.dedup();
        v
    };
    let (mi, mu) = (missing(&ins, ins_runs), missing(&upd, upd_runs));
    ck.ok(
        "LOST RUNS: every committed insert ran the trigger",
        mi.is_empty(),
        || format!("{} of {} missing: {mi:?}", mi.len(), ins.len()),
    );
    ck.ok(
        "LOST RUNS: every committed update ran the trigger",
        mu.is_empty(),
        || format!("{} of {} missing: {mu:?}", mu.len(), upd.len()),
    );
    let (ti, tu) = (twice(ins_runs), twice(upd_runs));
    ck.ok(
        "no change ran twice",
        ti.is_empty() && tu.is_empty(),
        || format!("inserts {ti:?} updates {tu:?}"),
    );
    ck.ok(
        "no run of a change that wasn't committed",
        got == want,
        || format!("{got} runs for {want} changes"),
    );

    let _ = sql(&mut c, "DROP TRIGGER count_runs").await;
    let _ = sql(&mut c, &format!("DROP DATABASE IF EXISTS {SDB}")).await;
    println!(
        "after-commit runs across retypes: {} checks, {} failed",
        ck.n,
        ck.failed.len()
    );
    assert!(ck.failed.is_empty(), "{:#?}", ck.failed);
}
