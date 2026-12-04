//! Session settings the gateway takes are honoured, and the ones it can't
//! honour are refused (SE1560–SE1563): never taken and ignored.
//!
//! - MariaDB's `SET STATEMENT v = x FOR <statement>` (3307): the variables
//!   hold for the statement alone (MariaDB Connector/J sends it for query
//!   timeouts and max rows, as text and prepared);
//! - `sql_select_limit` limits a top-level `SELECT`'s rows;
//! - `max_statement_time` (3307) fails a statement past it with 1969;
//!   3306's `max_execution_time` and its hint are MySQL's;
//! - `sql_safe_updates`, `sql_notes`, `auto_increment_increment`;
//! - refused: `sql_auto_is_null = 1`, `sql_quote_show_create = 0`,
//!   `session_track_state_change = ON`.
//!
//! Runs on the stack of `tools/live/stack.sh` (one gateway is enough):
//!
//! ```sh
//! tools/live/stack.sh up 1 && tools/live/stack.sh tenant live
//! eval "$(tools/live/stack.sh env live | grep -v -- --endpoint | sed 's/^/export /')"
//! cargo test -p sprig-gateway --test session_settings_live -- --ignored --nocapture --test-threads 1
//! ```

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::print_stdout,
    missing_docs
)]

use std::time::{Duration, Instant};

use mysql_async::prelude::Queryable;
use mysql_async::{Conn, OptsBuilder, SslOpts};

fn var(name: &str) -> String {
    std::env::var(name)
        .ok()
        .filter(|s| !s.is_empty())
        .unwrap_or_else(|| panic!("live test run without {name}: see tools/live/README.md"))
}

async fn connect(addr_var: &str) -> Conn {
    let addr = var(addr_var);
    let (host, port) = addr.rsplit_once(':').unwrap();
    let o = OptsBuilder::default()
        .ip_or_hostname(host)
        .tcp_port(port.parse().unwrap())
        .user(Some(var("SPRIG_LIVE_USER")))
        .pass(Some(var("SPRIG_LIVE_PASSWORD")))
        .ssl_opts(Some(
            SslOpts::default().with_danger_accept_invalid_certs(true),
        ))
        .prefer_socket(false);
    Conn::new(o).await.expect("login")
}

async fn must(c: &mut Conn, q: &str) {
    c.query_drop(q).await.unwrap_or_else(|e| panic!("{q}: {e}"));
}

async fn ints(c: &mut Conn, q: &str) -> Vec<i64> {
    c.query(q).await.unwrap_or_else(|e| panic!("{q}: {e}"))
}

async fn code(c: &mut Conn, q: &str) -> u16 {
    match c.query_drop(q).await {
        Ok(()) => 0,
        Err(mysql_async::Error::Server(e)) => e.code,
        Err(e) => panic!("{q}: {e}"),
    }
}

async fn setup(c: &mut Conn) {
    must(c, "DROP DATABASE IF EXISTS sessset").await;
    must(c, "CREATE DATABASE sessset").await;
    must(c, "USE sessset").await;
    must(
        c,
        "CREATE TABLE t (id INT PRIMARY KEY AUTO_INCREMENT, k INT, UNIQUE KEY uk (k))",
    )
    .await;
    must(c, "INSERT INTO t (k) VALUES (1),(2),(3),(4),(5)").await;
}

async fn common(addr_var: &str) {
    let mut c = connect(addr_var).await;
    setup(&mut c).await;
    // sql_select_limit: a top-level SELECT only; its own LIMIT wins.
    must(&mut c, "SET sql_select_limit = 2").await;
    assert_eq!(ints(&mut c, "SELECT k FROM t ORDER BY k").await, [1, 2]);
    assert_eq!(
        ints(&mut c, "SELECT k FROM t ORDER BY k LIMIT 3").await,
        [1, 2, 3]
    );
    assert_eq!(
        ints(&mut c, "SELECT COUNT(*) FROM (SELECT k FROM t) d").await,
        [5]
    );
    assert_eq!(
        ints(
            &mut c,
            "SELECT k FROM t WHERE k IN (SELECT k FROM t) ORDER BY k"
        )
        .await,
        [1, 2]
    );
    assert_eq!(code(&mut c, "SET sql_select_limit = 'x'").await, 1232);
    must(&mut c, "SET sql_select_limit = DEFAULT").await;
    assert_eq!(ints(&mut c, "SELECT COUNT(*) FROM t").await, [5]);
    // The same, prepared.
    must(&mut c, "SET sql_select_limit = 1").await;
    let rows: Vec<i64> = c
        .exec("SELECT k FROM t WHERE k > ? ORDER BY k", (0,))
        .await
        .unwrap();
    assert_eq!(rows, [1]);
    must(&mut c, "SET sql_select_limit = DEFAULT").await;

    // sql_safe_updates: a whole-table write without a key is 1175.
    must(&mut c, "SET sql_safe_updates = 1").await;
    assert_eq!(
        code(&mut c, "UPDATE t SET k = k + 0 WHERE k + 0 = 9").await,
        1175
    );
    assert_eq!(code(&mut c, "DELETE FROM t WHERE k = 99").await, 0);
    assert_eq!(code(&mut c, "UPDATE t SET k = k WHERE id = 1").await, 0);
    must(&mut c, "SET sql_safe_updates = 0").await;

    // sql_notes = 0: no note counted.
    must(&mut c, "SET sql_notes = 0").await;
    must(&mut c, "DROP TABLE IF EXISTS nosuch").await;
    assert_eq!(ints(&mut c, "SELECT @@warning_count").await, [0]);
    must(&mut c, "SET sql_notes = 1").await;
    must(&mut c, "DROP TABLE IF EXISTS nosuch").await;
    assert_eq!(ints(&mut c, "SELECT @@warning_count").await, [1]);

    // auto_increment_increment.
    must(
        &mut c,
        "CREATE TABLE a (id INT PRIMARY KEY AUTO_INCREMENT, v INT)",
    )
    .await;
    must(&mut c, "SET auto_increment_increment = 2").await;
    must(&mut c, "INSERT INTO a (v) VALUES (1),(2)").await;
    assert_eq!(ints(&mut c, "SELECT id FROM a ORDER BY id").await, [1, 3]);
    must(&mut c, "SET auto_increment_increment = DEFAULT").await;

    // Refused rather than ignored.
    for q in [
        "SET sql_auto_is_null = 1",
        "SET sql_quote_show_create = 0",
        "SET session_track_state_change = ON",
    ] {
        assert_eq!(code(&mut c, q).await, 39960, "{q}");
    }
    must(
        &mut c,
        "SET sql_auto_is_null = 0, sql_quote_show_create = 1",
    )
    .await;
    must(&mut c, "DROP DATABASE sessset").await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "live: needs SPRIG_LIVE_GW1_MARIADB, SPRIG_LIVE_USER, SPRIG_LIVE_PASSWORD; tools/live/README.md"]
async fn settings_on_3307() {
    common("SPRIG_LIVE_GW1_MARIADB").await;
    let mut c = connect("SPRIG_LIVE_GW1_MARIADB").await;
    setup(&mut c).await;
    // SET STATEMENT: for the statement alone, as text and prepared.
    assert_eq!(
        ints(
            &mut c,
            "SET STATEMENT sql_select_limit = 2 FOR SELECT k FROM t ORDER BY k"
        )
        .await,
        [1, 2]
    );
    assert_eq!(ints(&mut c, "SELECT COUNT(*) FROM t").await, [5]);
    let rows: Vec<i64> = c
        .exec(
            "SET STATEMENT max_statement_time = 10, sql_select_limit = 3 FOR SELECT k FROM t WHERE k > ? ORDER BY k",
            (1,),
        )
        .await
        .unwrap();
    assert_eq!(rows, [2, 3, 4]);
    assert_eq!(
        ints(&mut c, "SELECT @@sql_select_limit = 18446744073709551615").await,
        [1]
    );
    // MariaDB's 1971 for a variable it can't scope.
    assert_eq!(
        code(&mut c, "SET STATEMENT autocommit = 0 FOR SELECT 1").await,
        1971
    );
    // max_statement_time: 1969, as text, in SET STATEMENT, and in a query.
    must(&mut c, "SET max_statement_time = 0.3").await;
    let t0 = Instant::now();
    assert_eq!(code(&mut c, "SELECT SLEEP(2)").await, 1969);
    assert!(t0.elapsed() < Duration::from_millis(1500));
    assert_eq!(code(&mut c, "SELECT k, SLEEP(0.2) FROM t").await, 1969);
    // DO answers OK, as MariaDB does.
    assert_eq!(code(&mut c, "DO SLEEP(1)").await, 0);
    must(&mut c, "SET max_statement_time = 0").await;
    assert_eq!(
        code(
            &mut c,
            "SET STATEMENT max_statement_time = 0.3 FOR SELECT SLEEP(2)"
        )
        .await,
        1969
    );
    assert_eq!(ints(&mut c, "SELECT SLEEP(0.1)").await, [0]);
    assert_eq!(code(&mut c, "SET max_execution_time = 5").await, 1193);
    // INSERT ... RETURNING (SE1564).
    let r: Vec<(i64, i64)> = c
        .query("INSERT INTO t (k) VALUES (10), (11) RETURNING id, k")
        .await
        .unwrap();
    assert_eq!(r, [(6, 10), (7, 11)]);
    let r: Vec<(i64, i64)> = c
        .exec("INSERT INTO t (k) VALUES (?) RETURNING id, k", (12,))
        .await
        .unwrap();
    assert_eq!(r, [(8, 12)]);
    must(&mut c, "DROP DATABASE sessset").await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "live: needs SPRIG_LIVE_GW1_MYSQL, SPRIG_LIVE_USER, SPRIG_LIVE_PASSWORD; tools/live/README.md"]
async fn settings_on_3306() {
    common("SPRIG_LIVE_GW1_MYSQL").await;
    let mut c = connect("SPRIG_LIVE_GW1_MYSQL").await;
    setup(&mut c).await;
    // A client's SET STATEMENT is MySQL's syntax error; the hints work.
    assert_eq!(
        code(&mut c, "SET STATEMENT sql_select_limit = 1 FOR SELECT 1").await,
        1064
    );
    assert_eq!(
        ints(
            &mut c,
            "SELECT /*+ SET_VAR(sql_select_limit = 1) */ k FROM t ORDER BY k"
        )
        .await,
        [1]
    );
    // max_execution_time: SLEEP gives 1, a statement of many rows 3024.
    must(&mut c, "SET max_execution_time = 300").await;
    assert_eq!(ints(&mut c, "SELECT @@max_execution_time").await, [300]);
    assert_eq!(ints(&mut c, "SELECT SLEEP(2)").await, [1]);
    assert_eq!(code(&mut c, "SELECT k, SLEEP(0.2) FROM t").await, 3024);
    must(&mut c, "SET max_execution_time = DEFAULT").await;
    assert_eq!(
        ints(&mut c, "SELECT /*+ MAX_EXECUTION_TIME(300) */ SLEEP(2)").await,
        [1]
    );
    assert_eq!(code(&mut c, "SET max_statement_time = 1").await, 1193);
    assert_eq!(
        code(&mut c, "INSERT INTO t (k) VALUES (10) RETURNING id").await,
        1064
    );
    must(&mut c, "DROP DATABASE sessset").await;
}
