//! `Plan::Graph`, live: a `GRAPH_TABLE` statement through a gateway.
//!
//! ```sh
//! export SPRIG_TEST_SQL_ADDR=127.0.0.1:28306 SPRIG_TEST_BOLT_ADDR=127.0.0.1:28687
//! export SPRIG_TEST_GT_USER=globex.app SPRIG_TEST_BOLT_PASSWORD=sprig-dev-app
//! cargo test -p sprig-graph --test graph_table_live -- --nocapture
//! ```
//!
//! Without the variables the test skips. (The two-cluster comparison with
//! one unsharded MariaDB went with the MariaDB clusters and shard moves.)

#![allow(
    clippy::too_many_lines,
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::many_single_char_names,
    clippy::type_complexity
)]

use std::time::Instant;

use mysql_async::prelude::Queryable;
use sprig_proto_bolt::PackValue;
use sprig_proto_bolt::client::{BoltClient, ClientError};
use tokio::net::TcpStream;

fn env(k: &str) -> Option<String> {
    std::env::var(k).ok().filter(|v| !v.is_empty())
}

async fn bolt(addr: &str, user: &str, pw: &str) -> Result<BoltClient<TcpStream>, ClientError> {
    let s = TcpStream::connect(addr).await.map_err(|e| ClientError {
        code: String::new(),
        message: e.to_string(),
    })?;
    let mut c = BoltClient::handshake(s, None).await?;
    c.login(user, pw).await?;
    Ok(c)
}

async fn gateway(addr: &str, user: &str, pw: &str) -> mysql_async::Conn {
    let (host, port) = addr.split_once(':').expect("host:port");
    let opts = mysql_async::OptsBuilder::default()
        .ip_or_hostname(host)
        .tcp_port(port.parse().expect("port"))
        .user(Some(user.to_owned()))
        .pass(Some(pw.to_owned()))
        .ssl_opts(Some(
            mysql_async::SslOpts::default()
                .with_danger_accept_invalid_certs(true)
                .with_danger_skip_domain_validation(true),
        ));
    mysql_async::Conn::new(opts).await.expect("gateway login")
}

/// Rows as text, in the order they came.
async fn rows(c: &mut mysql_async::Conn, q: &str) -> Result<Vec<String>, String> {
    let r: Vec<mysql_async::Row> = c.query(q).await.map_err(|e| format!("{q}: {e}"))?;
    Ok(r.into_iter()
        .map(|row| {
            (0..row.len())
                .map(|i| match row.as_ref(i) {
                    Some(mysql_async::Value::NULL) | None => "NULL".to_owned(),
                    Some(mysql_async::Value::Bytes(b)) => String::from_utf8_lossy(b).into_owned(),
                    Some(v) => v.as_sql(true).trim_matches('\'').to_owned(),
                })
                .collect::<Vec<_>>()
                .join("|")
        })
        .collect())
}

/// A `GRAPH_TABLE` statement that reads no
/// distributed table takes rows past the 16 MB inline limit from session
/// temporary tables instead of failing with 39903.
#[ignore = "live: needs SPRIG_TEST_SQL_ADDR, SPRIG_TEST_BOLT_ADDR, SPRIG_TEST_GT_USER, ...; tools/live/README.md"]
#[tokio::test]
async fn graph_table_rows_past_the_inline_limit() {
    const N: i64 = 2600;
    const LEN: i64 = 7000;
    let (Some(sql), Some(baddr), Some(user), Some(pw)) = (
        env("SPRIG_TEST_SQL_ADDR"),
        env("SPRIG_TEST_BOLT_ADDR"),
        env("SPRIG_TEST_GT_USER"),
        env("SPRIG_TEST_BOLT_PASSWORD"),
    ) else {
        eprintln!(
            "skipped: SPRIG_TEST_SQL_ADDR / SPRIG_TEST_BOLT_ADDR / SPRIG_TEST_GT_USER not set"
        );
        panic!("live test run without its environment: see tools/live/README.md");
    };
    let mut g = gateway(&sql, &user, &pw).await;
    g.query_drop("CREATE DATABASE IF NOT EXISTS r8seven_big")
        .await
        .unwrap();
    g.query_drop("DROP GRAPH IF EXISTS r8seven_big.g")
        .await
        .unwrap();
    g.query_drop("CREATE GRAPH r8seven_big.g").await.unwrap();
    let mut b = bolt(&baddr, &user, &pw).await.expect("bolt login");
    let db = vec![("db", PackValue::str("r8seven_big.g"))];
    let s: String = "abcdefghij".repeat(700);
    let started = Instant::now();
    for lo in (1..=N).step_by(200) {
        b.query(
            &format!(
                "UNWIND range({lo}, {}) AS i CREATE (:Big {{id: i, s: $s}})",
                (lo + 199).min(N)
            ),
            vec![("s", PackValue::String(s.clone()))],
            db.clone(),
        )
        .await
        .expect("big nodes");
    }
    eprintln!("{N} nodes of {LEN} characters in {:?}", started.elapsed());
    let q = "SELECT COUNT(*), SUM(LENGTH(x.s)), MIN(x.id), MAX(x.id) FROM GRAPH_TABLE (r8seven_big.g \
             MATCH (n IS Big) COLUMNS (n.id AS id, n.s AS s)) AS x";
    let t = Instant::now();
    let got = rows(&mut g, q).await.expect("past 16 MB");
    eprintln!(
        "about {} MB of rows through temporary tables in {:?}",
        (N * LEN) >> 20,
        t.elapsed()
    );
    assert_eq!(got, vec![format!("{N}|{}|1|{N}", N * LEN)]);
    // Ordered rows with a filter that the graph applies.
    let got = rows(
        &mut g,
        "SELECT x.id, LENGTH(x.s) FROM GRAPH_TABLE (r8seven_big.g MATCH (n IS Big) \
         COLUMNS (n.id AS id, n.s AS s)) AS x WHERE x.id > 2597 ORDER BY x.id",
    )
    .await
    .unwrap();
    assert_eq!(got, ["2598|7000", "2599|7000", "2600|7000"]);
    // The next statement on the session runs as before (the tables are
    // dropped first), and the big statement runs again.
    assert_eq!(rows(&mut g, "SELECT 1").await.unwrap(), ["1"]);
    let got = rows(&mut g, q).await.expect("again");
    assert_eq!(got.len(), 1);
    if env("SPRIG_TEST_GT_KEEP").is_none() {
        g.query_drop("DROP GRAPH IF EXISTS r8seven_big.g")
            .await
            .unwrap();
        g.query_drop("DROP DATABASE IF EXISTS r8seven_big")
            .await
            .unwrap();
    }
}
