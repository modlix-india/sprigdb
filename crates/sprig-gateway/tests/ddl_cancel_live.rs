//! A long `ALTER TABLE` on an engine table whose client goes away (its
//! socket closed, or `KILL QUERY` from another session) leaves nothing
//! holding the table: the same `ALTER` from a new session succeeds within
//! seconds (the waiting statement resolves the abandoned job at once).
//! An online rewrite whose client goes away is rolled back by its own
//! process within about a minute (SE2056), and the same `ALTER` then runs.
//!
//! Needs the local stack of `tools/live/stack.sh` and a tenant made by
//! `stack.sh tenant`:
//!
//! ```sh
//! tools/live/stack.sh up 1
//! tools/live/stack.sh tenant live
//! eval "$(tools/live/stack.sh env live | sed 's/^/export /')"
//! cargo test -p sprig-gateway --test ddl_cancel_live -- --ignored --test-threads 1
//! ```
//!
//! The variables are `stack.sh env`'s (`SPRIG_LIVE_USER`,
//! `SPRIG_LIVE_PASSWORD`, `SPRIG_LIVE_GW1_MYSQL`). Works in the database
//! `ddl_cancel`, dropped at the end.

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::print_stdout,
    missing_docs
)]

use std::time::{Duration, Instant};

use mysql_async::prelude::Queryable;
use mysql_async::{Conn, OptsBuilder, SslOpts};

const ROWS: i64 = 200_000;
/// How long the same `ALTER` may take to get through after its first
/// client went away (the first one's own rollback included).
const BOUND: Duration = Duration::from_secs(30);

fn var(k: &str) -> String {
    std::env::var(k).unwrap_or_else(|_| {
        panic!("{k} is not set (a live test: see this file's docs and tools/live/README.md)")
    })
}

async fn try_conn(addr: &str, db: Option<&str>) -> mysql_async::Result<Conn> {
    let (host, port) = addr.rsplit_once(':').unwrap();
    let opts = OptsBuilder::default()
        .ip_or_hostname(host)
        .tcp_port(port.parse().unwrap())
        .user(Some(var("SPRIG_LIVE_USER")))
        .pass(Some(var("SPRIG_LIVE_PASSWORD")))
        .db_name(db)
        .prefer_socket(false)
        .ssl_opts(Some(
            SslOpts::default()
                .with_danger_accept_invalid_certs(true)
                .with_danger_skip_domain_validation(true),
        ));
    Conn::new(opts).await
}

async fn conn(addr: &str, db: Option<&str>) -> Conn {
    try_conn(addr, db).await.unwrap()
}

async fn must(c: &mut Conn, q: &str) {
    c.query_drop(q).await.unwrap_or_else(|e| panic!("{q}: {e}"));
}

/// Runs `sql` from new sessions until it succeeds; the time it took.
async fn until_ok(addr: &str, sql: &str) -> Duration {
    let t0 = Instant::now();
    loop {
        let r = async {
            let mut c = try_conn(addr, Some("ddl_cancel")).await?;
            c.query_drop(sql).await
        }
        .await;
        match r {
            Ok(()) => return t0.elapsed(),
            Err(e) => {
                assert!(
                    t0.elapsed() < BOUND * 4,
                    "{sql}: still failing after {:?}: {e}",
                    t0.elapsed()
                );
                println!("  {:?}: {e}", t0.elapsed());
                tokio::time::sleep(Duration::from_millis(500)).await;
            }
        }
    }
}

/// Table `big` of database `ddl_cancel` (the session's), [`ROWS`] rows.
async fn create_big(c: &mut Conn) {
    must(
        c,
        "CREATE TABLE big (id INT PRIMARY KEY, body TEXT, n INT NOT NULL)",
    )
    .await;
    for start in (0..ROWS).step_by(2000) {
        let vals: Vec<String> = (start..start + 2000)
            .map(|i| format!("({i}, 'row number {i} of the long table', {})", i % 97))
            .collect();
        must(c, &format!("INSERT INTO big VALUES {}", vals.join(", "))).await;
    }
}

/// `big`'s online schema change job (kind, state), if it has one.
async fn job_of_big(c: &mut Conn) -> Option<(String, String)> {
    c.query_first(
        "SELECT KIND, STATE FROM information_schema.SPRIG_DDL_JOBS \
         WHERE TABLE_SCHEMA = 'ddl_cancel' AND TABLE_NAME = 'big'",
    )
    .await
    .unwrap()
}

#[ignore = "live: needs SPRIG_LIVE_USER, SPRIG_LIVE_PASSWORD, SPRIG_LIVE_GW1_MYSQL; tools/live/README.md"]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_alter_whose_client_goes_away_leaves_the_table_free() {
    let addr = var("SPRIG_LIVE_GW1_MYSQL");
    let mut c = conn(&addr, None).await;
    must(&mut c, "DROP DATABASE IF EXISTS ddl_cancel").await;
    must(&mut c, "CREATE DATABASE ddl_cancel").await;
    must(&mut c, "USE ddl_cancel").await;
    create_big(&mut c).await;
    for how in ["close", "kill"] {
        let sql =
            format!("ALTER TABLE big ADD COLUMN s_{how} INT GENERATED ALWAYS AS (n + 1) STORED");
        let mut a = conn(&addr, Some("ddl_cancel")).await;
        let id = a.id();
        let first = sql.clone();
        let task =
            tokio::spawn(async move { a.query_drop(first).await.map_err(|e| e.to_string()) });
        tokio::time::sleep(Duration::from_millis(1500)).await;
        if how == "close" {
            // The client goes away: its socket closes.
            task.abort();
        } else {
            let mut k = conn(&addr, None).await;
            must(&mut k, &format!("KILL QUERY {id}")).await;
        }
        let first_outcome = task.await;
        println!("{how}: the first ALTER: {first_outcome:?}");
        let took = until_ok(&addr, &sql).await;
        println!("{how}: the same ALTER again took {took:?}");
        assert!(took < BOUND, "{how}: the table was held for {took:?}");
        let mut c = conn(&addr, Some("ddl_cancel")).await;
        let n: Option<i64> = c
            .query_first(format!("SELECT COUNT(*) FROM big WHERE s_{how} = n + 1"))
            .await
            .unwrap();
        assert_eq!(n, Some(ROWS), "{how}");
    }
    let mut c = conn(&addr, None).await;
    must(&mut c, "DROP DATABASE ddl_cancel").await;
}

/// SE2056: an online rewrite (`MODIFY n SMALLINT`, built as the table's
/// next row generation, SE1665) whose client goes away mid-backfill is
/// taken over and rolled back by its own process, as a dead owner's job
/// would be: its job goes, the definition carries no state, and the same
/// `ALTER` then runs through.
#[ignore = "live: needs SPRIG_LIVE_USER, SPRIG_LIVE_PASSWORD, SPRIG_LIVE_GW1_MYSQL; tools/live/README.md"]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_rewrite_whose_client_goes_away_is_rolled_back() {
    let addr = var("SPRIG_LIVE_GW1_MYSQL");
    let mut c = conn(&addr, None).await;
    must(&mut c, "DROP DATABASE IF EXISTS ddl_cancel").await;
    must(&mut c, "CREATE DATABASE ddl_cancel").await;
    must(&mut c, "USE ddl_cancel").await;
    create_big(&mut c).await;
    for (how, ty) in [("close", "smallint"), ("kill", "tinyint")] {
        let sql = format!("ALTER TABLE big MODIFY n {ty} NOT NULL");
        let mut a = conn(&addr, Some("ddl_cancel")).await;
        let id = a.id();
        let first = sql.clone();
        let task =
            tokio::spawn(async move { a.query_drop(first).await.map_err(|e| e.to_string()) });
        // Once the rewrite is backfilling.
        let t0 = Instant::now();
        loop {
            let job = job_of_big(&mut c).await;
            if job
                .as_ref()
                .is_some_and(|(k, s)| k == "rewrite" && s.contains("backfill"))
            {
                println!("{how}: the rewrite backfills after {:?}", t0.elapsed());
                break;
            }
            assert!(
                !task.is_finished(),
                "{how}: the ALTER ended before its backfill was seen (job {job:?})"
            );
            assert!(t0.elapsed() < BOUND * 2, "{how}: no backfill seen: {job:?}");
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        if how == "close" {
            task.abort();
        } else {
            let mut k = conn(&addr, None).await;
            must(&mut k, &format!("KILL QUERY {id}")).await;
        }
        println!("{how}: the first ALTER: {:?}", task.await);
        // The job goes (each statement lets the node look for jobs to take
        // over, at most every 30 s).
        let t1 = Instant::now();
        loop {
            let _: Option<i64> = c
                .query_first("SELECT COUNT(*) FROM big WHERE id < 10")
                .await
                .unwrap();
            let Some(job) = job_of_big(&mut c).await else {
                break;
            };
            assert!(
                t1.elapsed() < BOUND * 2 + BOUND / 2,
                "{how}: the rewrite's job is still there after {:?}: {job:?}",
                t1.elapsed()
            );
            tokio::time::sleep(Duration::from_secs(1)).await;
        }
        println!("{how}: the rewrite's job went after {:?}", t1.elapsed());
        let (_, text): (String, String) = c
            .query_first("SHOW CREATE TABLE big")
            .await
            .unwrap()
            .unwrap();
        assert!(!text.contains("sprig_state"), "{how}: {text}");
        let took = until_ok(&addr, &sql).await;
        println!("{how}: the same ALTER again took {took:?}");
        assert!(took < BOUND, "{how}: the table was held for {took:?}");
        let (_, text): (String, String) = c
            .query_first("SHOW CREATE TABLE big")
            .await
            .unwrap()
            .unwrap();
        assert!(
            text.contains(&format!("`n` {ty} NOT NULL")),
            "{how}: {text}"
        );
        let n: Option<i64> = c
            .query_first("SELECT COUNT(*) FROM big WHERE n = id % 97")
            .await
            .unwrap();
        assert_eq!(n, Some(ROWS), "{how}");
    }
    let mut c = conn(&addr, None).await;
    must(&mut c, "DROP DATABASE ddl_cancel").await;
}
