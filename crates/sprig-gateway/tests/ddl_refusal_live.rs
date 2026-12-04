//! A DDL statement the gateway refuses answers with exactly one error
//! packet, and the connection goes on (SE1480): the next statement on the
//! same connection runs, on the same connection id.
//!
//! Before SE1480 a statement the engine refused at its physical step
//! (`CREATE INDEX i ON t ((ABS(c)))` on 3306: 39960) was answered with
//! two error packets; the client read the second as the next statement's
//! answer and the connection broke (`PyMySQL`'s "Packet sequence number
//! wrong", the CLI's 2013). Every class of refusal is tried here, on both
//! ports: the engine's own (39960), definition errors, names that exist
//! or don't, keys, foreign keys, syntax, views, routines and triggers.
//!
//! Runs on the stack of `tools/live/stack.sh` (one gateway is enough):
//!
//! ```sh
//! tools/live/stack.sh up 1 && tools/live/stack.sh tenant live
//! eval "$(tools/live/stack.sh env live | grep -v -- --endpoint | sed 's/^/export /')"
//! cargo test -p sprig-gateway --test ddl_refusal_live -- --ignored --nocapture --test-threads 1
//! ```

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::print_stdout,
    missing_docs
)]

use std::time::Duration;

use mysql_async::prelude::Queryable;
use mysql_async::{Conn, OptsBuilder, SslOpts};
use tokio::time::timeout;

/// How long a statement may take before the connection counts as hung (a
/// client that read a stray packet waits for an answer that never comes).
const WAIT: Duration = Duration::from_secs(10);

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

async fn conn_id(c: &mut Conn) -> u64 {
    c.query_first("SELECT CONNECTION_ID()")
        .await
        .unwrap()
        .unwrap()
}

/// Refused DDL statements, one per class: (label, statement). Each runs
/// in database `ddlref` holding `pony (id, weight, n)` with two rows of
/// the same `n`, and `par (id)`.
const REFUSED: &[(&str, &str)] = &[
    // The engine refuses the physical change (39960 on 3306; 3307 has no
    // functional key parts: 1064).
    (
        "functional index",
        "CREATE INDEX abs_idx ON pony ((ABS(weight)))",
    ),
    (
        "functional index by ALTER",
        "ALTER TABLE pony ADD INDEX abs2 ((ABS(weight)))",
    ),
    // (3306 only: MariaDB takes it.)
    (
        "BLOB with a constant default",
        "CREATE TABLE b1 (id INT PRIMARY KEY, b LONGBLOB DEFAULT 'x')",
    ),
    (
        "invalid default",
        "CREATE TABLE b2 (id INT PRIMARY KEY, i INT DEFAULT 'abc')",
    ),
    ("table exists", "CREATE TABLE pony (id INT)"),
    ("no such table", "ALTER TABLE nosuch ADD COLUMN x INT"),
    ("duplicate key name", "CREATE INDEX ix ON pony (weight)"),
    ("no such key", "ALTER TABLE pony DROP INDEX nope"),
    ("duplicate values", "CREATE UNIQUE INDEX u ON pony (n)"),
    ("no such column", "CREATE INDEX ic ON pony (nocol)"),
    ("duplicate column", "ALTER TABLE pony ADD COLUMN n INT"),
    (
        "foreign key to no table",
        "CREATE TABLE ch (id INT PRIMARY KEY, p INT, FOREIGN KEY (p) REFERENCES nopar (id))",
    ),
    ("syntax", "CREATE TABLE s1 (id INT PRIMARY KEY,,)"),
    ("no such database", "DROP DATABASE ddlref_nosuch"),
    (
        "view of no column",
        "CREATE VIEW v1 AS SELECT nocol FROM pony",
    ),
    (
        "trigger on no table",
        "CREATE TRIGGER tr BEFORE INSERT ON nosuch FOR EACH ROW SET @x = 1",
    ),
    (
        "routine exists",
        "CREATE PROCEDURE pr() BEGIN SELECT 2; END",
    ),
    ("drop of no table", "DROP TABLE nosuch"),
    ("rename to a taken name", "RENAME TABLE pony TO par"),
    ("truncate of no table", "TRUNCATE TABLE nosuch"),
];

async fn each_refusal_leaves_the_connection_usable(addr_var: &str) {
    let mut c = connect(addr_var).await;
    must(&mut c, "DROP DATABASE IF EXISTS ddlref").await;
    must(&mut c, "CREATE DATABASE ddlref").await;
    must(&mut c, "USE ddlref").await;
    must(
        &mut c,
        "CREATE TABLE pony (id INT PRIMARY KEY, weight DOUBLE, n VARCHAR(10))",
    )
    .await;
    must(&mut c, "INSERT INTO pony VALUES (1, 1, 'a'), (2, 2, 'a')").await;
    must(&mut c, "CREATE TABLE par (id INT PRIMARY KEY)").await;
    must(&mut c, "CREATE INDEX ix ON pony (n)").await;
    must(&mut c, "CREATE PROCEDURE pr() BEGIN SELECT 1; END").await;
    let mut id = conn_id(&mut c).await;
    let mut bad = Vec::new();
    for (label, sql) in REFUSED {
        // A connection that broke or hangs: noted, and a fresh one.
        macro_rules! broke {
            ($what:expr) => {{
                bad.push(format!("{label}: `{sql}`: {}", $what));
                c = connect(addr_var).await;
                must(&mut c, "USE ddlref").await;
                id = conn_id(&mut c).await;
                continue;
            }};
        }
        match timeout(WAIT, c.query_drop(*sql)).await {
            // MariaDB takes a BLOB's constant default; MySQL refuses it.
            Ok(Ok(())) if addr_var.ends_with("MARIADB") && label.starts_with("BLOB") => {
                must(&mut c, "DROP TABLE b1").await;
            }
            Ok(Ok(())) => bad.push(format!("{label}: `{sql}` was taken")),
            Ok(Err(mysql_async::Error::Server(e))) => {
                println!("{addr_var} {label}: {} {}", e.code, e.message);
            }
            Ok(Err(e)) => broke!(format!("broke the connection: {e}")),
            Err(_) => broke!("no answer"),
        }
        // The next statement on the same connection reads its own answer.
        match timeout(
            WAIT,
            c.query_first::<(String, u64), _>("SELECT 'after', CONNECTION_ID()"),
        )
        .await
        {
            Ok(Ok(Some((a, now)))) if a == "after" && now == id => {}
            other => broke!(format!("the next statement read {other:?}")),
        }
        // And the one after it (a second packet would be read here).
        let second = timeout(WAIT, c.query_first::<u64, _>("SELECT COUNT(*) FROM pony")).await;
        if !matches!(second, Ok(Ok(Some(2)))) {
            bad.push(format!(
                "{label}: `{sql}`: the second statement after it read {second:?}"
            ));
            c = connect(addr_var).await;
            must(&mut c, "USE ddlref").await;
            id = conn_id(&mut c).await;
        }
    }
    must(&mut c, "DROP DATABASE ddlref").await;
    assert!(bad.is_empty(), "{addr_var}:\n{}", bad.join("\n"));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "live: needs SPRIG_LIVE_GW1_MYSQL, SPRIG_LIVE_USER, SPRIG_LIVE_PASSWORD; tools/live/README.md"]
async fn refused_ddl_answers_once_on_3306() {
    each_refusal_leaves_the_connection_usable("SPRIG_LIVE_GW1_MYSQL").await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "live: needs SPRIG_LIVE_GW1_MARIADB, SPRIG_LIVE_USER, SPRIG_LIVE_PASSWORD; tools/live/README.md"]
async fn refused_ddl_answers_once_on_3307() {
    each_refusal_leaves_the_connection_usable("SPRIG_LIVE_GW1_MARIADB").await;
}
