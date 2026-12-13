//! Multi-table and subquery `UPDATE`/`DELETE` written a batch at a time as
//! their `SELECT` finds the rows (SE1230): the same answers, rows and
//! warnings as collecting every row first, and a large one finishes under
//! a memory governor that refuses collecting it.

use super::*;
use crate::engine::assign::Env;
use crate::engine::general::{RunArgs, Seed};
use crate::engine::multiwrite::{self, MultiWrite};
use crate::engine::session::{SessionTxn, Start};
use sprig_engine::txn::Isolation;

const T2: &str = "CREATE TABLE `t2` (\n  `id` int(11) NOT NULL,\n  `flag` int(11) NOT NULL,\n  `note` varchar(40) NOT NULL,\n  PRIMARY KEY (`id`)\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_uca1400_ai_ci";

const T3: &str = "CREATE TABLE `t3` (\n  `id` int(11) NOT NULL,\n  `aid` int(11) NOT NULL,\n  `n` int(11) NOT NULL,\n  PRIMARY KEY (`id`),\n  KEY `aid` (`aid`)\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_uca1400_ai_ci";

const WIDE: &str = "CREATE TABLE `wide` (\n  `id` int(11) NOT NULL,\n  `v` varchar(2000) NOT NULL,\n  PRIMARY KEY (`id`)\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_uca1400_ai_ci";

const SRC: &str = "CREATE TABLE `src` (\n  `id` int(11) NOT NULL,\n  `s` varchar(100) NOT NULL,\n  PRIMARY KEY (`id`)\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_uca1400_ai_ci";

/// The tables, under ids no other `fake()` and no other test uses: the
/// planner's row counts, statistics and row counters are kept for the
/// whole process per (tenant, table id), so tables of a shared id (another
/// test's 20,000-row sbtest1) would turn these tables' plans (SE2376).
fn fake() -> Fake {
    static NEXT: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(40_000);
    let base = NEXT.fetch_add(8, std::sync::atomic::Ordering::Relaxed);
    let mut f = Fake::new();
    for (n, o, sql) in [
        ("sbtest1", 0, WITH_K),
        ("owned", 1, OWNED),
        ("named", 2, NAMED),
        ("t2", 3, T2),
        ("t3", 4, T3),
        ("wide", 5, WIDE),
        ("src", 6, SRC),
    ] {
        let t = table::parse(ObjectId(base + o), 1, DB, sql);
        assert!(t.is_ok(), "{t:?}");
        f.tables.insert(n.into(), Arc::new(t));
    }
    f
}

/// Inserts `rows` (each a parenthesised value list) into `table`, 2,000 a
/// statement.
async fn insert(e: &Engine, f: &Fake, table: &str, rows: impl Iterator<Item = String>) {
    let rows: Vec<String> = rows.collect();
    for chunk in rows.chunks(2_000) {
        let sql = format!("INSERT INTO {table} VALUES {}", chunk.join(","));
        run(e, f, &sql, &[]).await.unwrap();
    }
}

/// sbtest1 (1,000 rows, `k` indexed), t2 (one row per sbtest1 row), t3
/// (1,500 rows: several per sbtest1 row for ids up to 700), owned (20).
async fn tables() -> (Engine, Fake, TempDir) {
    let (e, d) = mem();
    let f = fake();
    load(&e, &f, 1000).await;
    insert(
        &e,
        &f,
        "t2",
        (1..=1000).map(|i| format!("({i}, {}, 'n-{i}')", i % 2)),
    )
    .await;
    insert(
        &e,
        &f,
        "t3",
        (1..=1500).map(|i| format!("({i}, {}, {i})", i % 700 + 1)),
    )
    .await;
    insert(
        &e,
        &f,
        "owned",
        (1..=20).map(|i| format!("({i}, 'o', {})", i * 3)),
    )
    .await;
    (e, f, d)
}

fn bind_write(f: &Fake, sql: &str) -> sprig_common::Result<MultiWrite> {
    let cx = BindCtx {
        tenant: TENANT,
        names: f,
        current: Some(DB),
        backslash: true,
    };
    Ok(
        multiwrite::bind(&cx, sql, sprig_sql::lex::LexOptions::mariadb(), false)?
            .unwrap_or_else(|| panic!("{sql}: not a multi-table write")),
    )
}

/// Runs `w` in a transaction of its own (committed when it succeeds):
/// the outcome, and whether its rows went a batch at a time.
async fn write(
    e: &Engine,
    w: &MultiWrite,
    isolation: Isolation,
) -> sprig_common::Result<(Outcome, bool)> {
    let s = Seed::of(false);
    let a = RunArgs {
        tenant: TENANT.0,
        params: &[],
        seed: &s,
        deadline: None,
        stop: None,
    };
    let mut own = SessionTxn::default();
    let opts = TxnOptions {
        isolation,
        ..TxnOptions::default()
    };
    own.begin(e, opts, false, Start::default())?;
    if let Some(tx) = own.open_tx() {
        tx.set_env(Env::STRICT);
    }
    let r = e.multi_write_test(w, &a, &mut own).await;
    own.statement_done();
    match r {
        Ok(o) => {
            own.commit().await?;
            Ok(o)
        }
        Err(err) => {
            own.rollback();
            Err(err)
        }
    }
}

/// Every table's rows, in key order.
async fn contents(e: &Engine, f: &Fake) -> Vec<Vec<Vec<Datum>>> {
    let mut out = Vec::new();
    for t in ["sbtest1", "t2", "t3", "owned"] {
        out.push(rows_of(e, f, &format!("SELECT * FROM {t}")).await);
    }
    out
}

async fn rows_of(e: &Engine, f: &Fake, sql: &str) -> Vec<Vec<Datum>> {
    run(e, f, sql, &[]).await.unwrap().rows
}

/// What a write answered, comparable: affected rows, info, warnings, or
/// the error's code and text.
fn answer(r: &sprig_common::Result<(Outcome, bool)>) -> String {
    match r {
        Ok((o, _)) => format!(
            "ok {} {:?} {:?}",
            o.affected,
            o.info,
            o.conds
                .iter()
                .map(|c| (c.code, c.message.clone()))
                .collect::<Vec<_>>()
        ),
        Err(e) => format!("err {} {}", e.protocol().mysql_errno, e.message),
    }
}

/// Each statement collected and streamed, on fresh tables: the same
/// answers and the same rows after; the shapes SE1230 streams do stream
/// (on a multi-threaded runtime), the others collect.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn streamed_writes_answer_as_collected_ones() {
    // (statement, streams: `None` where the plan decides either way)
    let cases: &[(&str, Option<bool>)] = &[
        // One table with a function the single-table path doesn't compile.
        (
            "UPDATE sbtest1 SET pad = REPEAT('p', 20) WHERE id <= 900",
            Some(true),
        ),
        // ORDER BY and LIMIT across batches.
        (
            "UPDATE sbtest1 SET pad = CONCAT('y', id) WHERE id > 100 ORDER BY id DESC LIMIT 300",
            Some(true),
        ),
        // A join read from the target first; values from the other table.
        (
            "UPDATE sbtest1 a JOIN t2 b ON b.id = a.id SET a.pad = b.note, a.c = CONCAT(a.c, b.flag) WHERE a.id <= 990",
            Some(true),
        ),
        // Several joined rows per target row: the first match wins.
        (
            "UPDATE sbtest1 a JOIN t3 b ON b.aid = a.id SET a.pad = CONCAT('n', b.n) WHERE a.id < 1000",
            Some(true),
        ),
        // A column of the index the plan doesn't read through.
        ("UPDATE sbtest1 SET k = k + 1 WHERE id <= 700", Some(true)),
        // A subquery of another table.
        (
            "UPDATE sbtest1 SET pad = 'sq' WHERE id IN (SELECT aid FROM t3 WHERE n > 400)",
            None,
        ),
        (
            "UPDATE sbtest1 SET pad = (SELECT note FROM t2 WHERE t2.id = sbtest1.id) WHERE id <= 800",
            Some(true),
        ),
        // Deletes.
        ("DELETE FROM sbtest1 ORDER BY id DESC LIMIT 450", Some(true)),
        (
            "DELETE a FROM sbtest1 a JOIN t3 b ON b.aid = a.id WHERE b.n > 300",
            Some(true),
        ),
        ("DELETE FROM sbtest1 WHERE id IN (SELECT aid FROM t3)", None),
        // The plan may read the other table first (then collected).
        (
            "UPDATE sbtest1 a JOIN t2 b ON b.id = a.id SET a.pad = 'z' WHERE b.flag = 1 AND b.id <= 300",
            None,
        ),
        // Through the index whose column it changes, if the plan reads it.
        (
            "UPDATE sbtest1 SET k = k + 1 WHERE k BETWEEN 100 AND 3000",
            None,
        ),
        // A unique key broken half-way: everything undone.
        (
            "UPDATE owned o JOIN t2 b ON b.id = o.id SET o.v = IF(o.id = 15, 60, o.v + 1000)",
            None,
        ),
        // A NULL into a NOT NULL column at row 700, past two batches.
        (
            "UPDATE sbtest1 a JOIN t2 b ON b.id = a.id SET a.k = IF(a.id = 700, NULL, a.k + b.flag) WHERE a.id <= 990",
            Some(true),
        ),
        // Collected whatever the plan: the key moves, two targets, a
        // self-join, a subquery of the target.
        (
            "UPDATE sbtest1 a JOIN t2 b ON b.id = a.id SET a.id = a.id + 5000 WHERE b.flag = 1",
            Some(false),
        ),
        (
            "UPDATE sbtest1 a JOIN t2 b ON b.id = a.id SET a.pad = 'm', b.note = 'm'",
            Some(false),
        ),
        (
            "DELETE a, b FROM sbtest1 a JOIN t2 b ON b.id = a.id",
            Some(false),
        ),
        (
            "UPDATE sbtest1 a JOIN sbtest1 b ON b.id = a.id + 1 SET a.k = b.k",
            Some(false),
        ),
        (
            "UPDATE sbtest1 SET k = 0 WHERE id IN (SELECT id FROM sbtest1 WHERE k > 5000)",
            Some(false),
        ),
    ];
    for (sql, streams) in cases {
        for isolation in [Isolation::RepeatableRead, Isolation::ReadCommitted] {
            let (e1, f1, _d1) = tables().await;
            let mut w = bind_write(&f1, sql).unwrap_or_else(|x| panic!("{sql}: {x}"));
            let rule = w.stream.is_some();
            w.stream = None;
            let collected = write(&e1, &w, isolation).await;
            assert!(!matches!(collected, Ok((_, true))), "{sql}");
            let (e2, f2, _d2) = tables().await;
            let w = bind_write(&f2, sql).unwrap();
            let streamed = write(&e2, &w, isolation).await;
            assert_eq!(
                answer(&collected),
                answer(&streamed),
                "{sql} ({isolation:?})"
            );
            assert_eq!(
                contents(&e1, &f1).await,
                contents(&e2, &f2).await,
                "{sql} ({isolation:?})"
            );
            let did = streamed.as_ref().map_or(rule, |(_, s)| *s);
            let said: String = answer(&streamed).chars().take(70).collect();
            println!("{isolation:?} streamed {did}: {sql} -> {said}");
            assert!(rule || !did, "{sql}");
            if let Some(want) = streams {
                assert_eq!(did, *want, "{sql}: streamed (rule {rule})");
            }
        }
    }
}

/// The planner keeps a table's row count for the whole process, per
/// (tenant, table id), for 20 s (`general/storage.rs`), and its statistics
/// and row counters likewise (`stats.rs`): another test's engine holding a
/// table of the same id (`sysbench(20_000)`'s sbtest1, counted as large)
/// must not turn these tables' join around, or a write SE1230 streams
/// collects (SE2376).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn another_engines_table_of_the_same_id_turns_no_plan() {
    // sbtest1 as most engine tests have it (id 10), planned (so counted)
    // by a join that writes nothing.
    let (big, bf, _bd) = sysbench(20_000).await;
    let fill = bind_write(
        &bf,
        "UPDATE sbtest1 a JOIN sbtest1 b ON b.id = a.id SET a.pad = 'x' WHERE a.k < 0",
    )
    .unwrap();
    write(&big, &fill, Isolation::RepeatableRead).await.unwrap();
    let sql =
        "UPDATE sbtest1 a JOIN t3 b ON b.aid = a.id SET a.pad = CONCAT('n', b.n) WHERE a.id < 1000";
    let (e, f, _d) = tables().await;
    let w = bind_write(&f, sql).unwrap();
    assert!(w.stream.is_some(), "{sql}");
    let (_, streamed) = write(&e, &w, Isolation::RepeatableRead).await.unwrap();
    assert!(streamed, "{sql}");
}

/// On a current-thread runtime (no blocking section to write from) every
/// write collects, with the same answer.
#[tokio::test]
async fn a_current_thread_runtime_collects() {
    let (e, f, _d) = tables().await;
    let w = bind_write(
        &f,
        "UPDATE sbtest1 SET pad = REPEAT('q', 5) WHERE id <= 600",
    )
    .unwrap();
    assert!(w.stream.is_some());
    let (o, streamed) = write(&e, &w, Isolation::RepeatableRead).await.unwrap();
    assert!(!streamed);
    assert_eq!(
        o.info.as_deref(),
        Some("Rows matched: 600  Changed: 600  Warnings: 0")
    );
}

const CHILD: &str = "SPRIG_TEST_MULTIWRITE_CHILD";

/// SE1230's gate: a 30,000-row change through a join, each row's new value
/// 500 bytes, under a governor of 8 MiB (in a process of its own, as the
/// governor is the process's): collected, its rows pass the governor's
/// room and it is refused with 39003; streamed, it finishes and every row
/// changed.
#[test]
fn a_large_join_write_finishes_under_a_small_governor() {
    if std::env::var(CHILD).is_ok() {
        large_join_write_child();
        return;
    }
    let out = std::process::Command::new(std::env::current_exe().unwrap())
        .args([
            "--exact",
            "engine::tests::multiwrite::a_large_join_write_finishes_under_a_small_governor",
            "--nocapture",
            "--test-threads",
            "1",
        ])
        .env(CHILD, "1")
        .output()
        .unwrap();
    let text = format!(
        "{}{}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
    assert!(out.status.success(), "{text}");
    assert!(text.contains("multiwrite child: done"), "{text}");
}

fn large_join_write_child() {
    use sprig_common::memgov::{self, Config, Governor};
    let _ = memgov::install(
        Governor::new(8 << 20, Config::default()),
        Duration::from_secs(3600),
    );
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap();
    rt.block_on(async {
        const N: i64 = 30_000;
        let (e, d) = mem();
        let f = fake();
        insert(&e, &f, "wide", (1..=N).map(|i| format!("({i}, 'w')"))).await;
        insert(
            &e,
            &f,
            "src",
            (1..=N).map(|i| format!("({i}, 'abcdefghij')")),
        )
        .await;
        let sql = "UPDATE wide w JOIN src s ON s.id = w.id SET w.v = REPEAT(s.s, 50)";
        // Collected: refused, nothing changed.
        let mut w = bind_write(&f, sql).unwrap();
        assert!(w.stream.is_some());
        w.stream = None;
        let started = std::time::Instant::now();
        let err = write(&e, &w, Isolation::RepeatableRead)
            .await
            .expect_err("collecting 30,000 rows of 500 bytes under 8 MiB");
        assert_eq!(
            err.code(),
            Some(sprig_common::SprigCode::MemoryLimit),
            "{err}"
        );
        assert!(err.retryable, "{err}");
        println!(
            "multiwrite child: collected refused in {:?}: {err}",
            started.elapsed()
        );
        let left = rows_of(&e, &f, "SELECT v FROM wide").await;
        assert!(left.iter().all(|r| r[0] == s("w")));
        // Streamed: finishes, every row changed once.
        let w = bind_write(&f, sql).unwrap();
        let started = std::time::Instant::now();
        let (o, streamed) = write(&e, &w, Isolation::RepeatableRead).await.unwrap();
        println!("multiwrite child: streamed in {:?}", started.elapsed());
        assert!(streamed);
        assert_eq!(
            o.info.as_deref(),
            Some("Rows matched: 30000  Changed: 30000  Warnings: 0")
        );
        // (The ids of the rows with the new value: the 30,000 values
        // themselves, 15 MB, are more than one answer may hold under this
        // governor, SE1235.)
        let want = "abcdefghij".repeat(50);
        let after = rows_of(&e, &f, &format!("SELECT id FROM wide WHERE v = '{want}'")).await;
        assert_eq!(after.len(), 30_000);
        // One table alone: no keys remembered either.
        let w = bind_write(&f, "UPDATE wide SET v = REPEAT('x', 500) WHERE id <= 30000").unwrap();
        assert!(w.stream.as_ref().is_some_and(|r| r.alone));
        let (o, streamed) = write(&e, &w, Isolation::ReadCommitted).await.unwrap();
        assert!(streamed);
        assert_eq!(o.affected, 30_000);
        let g = memgov::global().unwrap().view(memgov::Class::Query);
        assert_eq!(g.used, 0, "everything given back: {g:?}");
        drop(d);
        println!("multiwrite child: done");
    });
}
