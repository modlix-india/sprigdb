//! Automatic statistics on a cluster of replicated gateways: rows written
//! (inserts alone, no read on the leader) make the node leading the
//! tenant's unit collect a table's statistics again, and every node's
//! estimates follow within a bound.
//!
//! Needs the local stack of `tools/live/stack.sh` with three gateways and
//! a tenant made by `stack.sh tenant`:
//!
//! ```sh
//! SPRIGDB_ENGINE_INSECURE_CLUSTER=true tools/live/stack.sh up 3
//! tools/live/stack.sh tenant live
//! eval "$(tools/live/stack.sh env live | sed 's/^/export /')"
//! export SPRIG_LIVE_TENANT_ID=$(tools/live/stack.sh ctl -o json tenant show live | jq .tenant_id)
//! cargo test -p sprig-gateway --test stats_refresh_live -- --ignored --test-threads 1
//! ```
//!
//! The variables are `stack.sh env`'s (`SPRIG_LIVE_USER`,
//! `SPRIG_LIVE_PASSWORD`, `SPRIG_LIVE_GW<n>_MYSQL` / `_HTTP` for gateways 1
//! to 3) and `SPRIG_LIVE_TENANT_ID`. Works in the database `stats_auto`,
//! dropped at the end.

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::too_many_lines,
    clippy::print_stdout,
    missing_docs
)]

use std::collections::BTreeMap;
use std::time::{Duration, Instant};

use mysql_async::prelude::Queryable;
use mysql_async::{Conn, OptsBuilder, SslOpts};
use serde_json::Value;
use tokio::io::{AsyncReadExt, AsyncWriteExt};

const ROWS: i64 = 20_000;
/// How long a node may take to show statistics taken again.
const BOUND: Duration = Duration::from_secs(45);

fn var(k: &str) -> String {
    std::env::var(k).unwrap_or_else(|_| {
        panic!("{k} is not set (a live test: see this file's docs and tools/live/README.md)")
    })
}

/// Gateway n's (MySQL, HTTP) addresses.
fn gateways() -> BTreeMap<u64, (String, String)> {
    (1..=3u64)
        .map(|n| {
            (
                n,
                (
                    var(&format!("SPRIG_LIVE_GW{n}_MYSQL")),
                    var(&format!("SPRIG_LIVE_GW{n}_HTTP")),
                ),
            )
        })
        .collect()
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

async fn http_get(addr: &str, path: &str) -> Value {
    let Ok(mut s) = tokio::net::TcpStream::connect(addr).await else {
        return Value::Null;
    };
    let req = format!("GET {path} HTTP/1.0\r\nHost: {addr}\r\n\r\n");
    if s.write_all(req.as_bytes()).await.is_err() {
        return Value::Null;
    }
    let mut out = Vec::new();
    let _ = s.read_to_end(&mut out).await;
    let text = String::from_utf8_lossy(&out);
    let body = text.split_once("\r\n\r\n").map_or("", |(_, b)| b);
    serde_json::from_str(body).unwrap_or(Value::Null)
}

/// The gateway among `up` that leads `unit`.
async fn current_leader(
    gw: &BTreeMap<u64, (String, String)>,
    unit: u64,
    up: &[u64],
) -> Option<u64> {
    for &n in up {
        let v = http_get(&gw[&n].1, "/admin/v1/engine/units").await;
        if v["units"].as_array().is_some_and(|a| {
            a.iter()
                .any(|u| u["unit"].as_u64() == Some(unit) && u["leading"].as_bool() == Some(true))
        }) {
            return Some(n);
        }
    }
    None
}

async fn leader_among(gw: &BTreeMap<u64, (String, String)>, unit: u64, up: &[u64]) -> u64 {
    let t0 = Instant::now();
    loop {
        if let Some(n) = current_leader(gw, unit, up).await {
            return n;
        }
        assert!(t0.elapsed() < Duration::from_secs(60), "no leader in 60 s");
        tokio::time::sleep(Duration::from_millis(300)).await;
    }
}

/// The planner's row estimate for `cond` on `t` at gateway `addr`.
async fn estimate(addr: &str, t: &str, cond: &str) -> i64 {
    let Ok(mut c) = try_conn(addr, Some("stats_auto")).await else {
        return -1;
    };
    let rows: Vec<mysql_async::Row> = c
        .query(format!("EXPLAIN SELECT * FROM {t} WHERE {cond}"))
        .await
        .unwrap_or_default();
    rows.first()
        .and_then(|r| r.get_opt::<Option<i64>, _>("rows"))
        .and_then(Result::ok)
        .flatten()
        .unwrap_or(-1)
}

/// Seconds until gateway `addr`'s estimate for `cond` lies in `want`, or
/// `None` within [`BOUND`] (the last estimate printed).
async fn until_in(
    addr: &str,
    t: &str,
    cond: &str,
    want: std::ops::RangeInclusive<i64>,
) -> Option<f64> {
    let t0 = Instant::now();
    loop {
        let e = estimate(addr, t, cond).await;
        if want.contains(&e) {
            return Some(t0.elapsed().as_secs_f64());
        }
        if t0.elapsed() > BOUND {
            println!("{addr}: estimate {e} for {cond}, wanted {want:?}");
            return None;
        }
        tokio::time::sleep(Duration::from_millis(1000)).await;
    }
}

async fn fill(c: &mut Conn, t: &str, from: i64, n: i64, a: impl Fn(i64) -> i64) {
    for start in (from..from + n).step_by(1000) {
        let vals: Vec<String> = (start..(start + 1000).min(from + n))
            .map(|i| format!("({i}, {})", a(i)))
            .collect();
        must(c, &format!("INSERT INTO {t} VALUES {}", vals.join(", "))).await;
    }
}

#[ignore = "live: needs SPRIG_LIVE_TENANT_ID, SPRIG_LIVE_USER, SPRIG_LIVE_PASSWORD, SPRIG_LIVE_GW1..3_MYSQL/_HTTP; tools/live/README.md"]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn statistics_follow_row_writes_on_every_node() {
    let gw = gateways();
    let all = [1u64, 2, 3];
    let unit: u64 = var("SPRIG_LIVE_TENANT_ID").parse().unwrap();
    let a = leader_among(&gw, unit, &all).await;
    let others: Vec<u64> = all.iter().copied().filter(|n| *n != a).collect();
    let mut c = conn(&gw[&a].0, None).await;
    must(&mut c, "DROP DATABASE IF EXISTS stats_auto").await;
    must(&mut c, "CREATE DATABASE stats_auto").await;
    must(&mut c, "USE stats_auto").await;
    must(
        &mut c,
        "CREATE TABLE t (id INT PRIMARY KEY, a INT, KEY ka (a))",
    )
    .await;
    fill(&mut c, "t", 0, ROWS, |i| i % 10).await;
    must(&mut c, "ANALYZE TABLE t").await;
    for n in all {
        let e = until_in(&gw[&n].0, "t", "a = 3", 1_000..=4_000).await;
        assert!(e.is_some(), "gw{n}: no statistics after ANALYZE TABLE");
        assert!(estimate(&gw[&n].0, "t", "a = 100").await < 100, "gw{n}");
    }
    // A quarter more rows, written on the leader, which then reads nothing:
    // the writes alone make it collect again; the followers read the record.
    fill(&mut c, "t", ROWS, ROWS / 4, |_| 100).await;
    drop(c);
    for &n in &others {
        let s = until_in(&gw[&n].0, "t", "a = 100", 2_500..=10_000).await;
        println!("gw{n} (follower): statistics again after {s:?} s");
        assert!(
            s.is_some(),
            "gw{n}: statistics not taken again within {BOUND:?}"
        );
    }
    let s = until_in(&gw[&a].0, "t", "a = 100", 2_500..=10_000).await;
    assert!(s.is_some(), "gw{a} (leader)");
    // Inserts alone into a table that never had statistics.
    let mut c = conn(&gw[&a].0, Some("stats_auto")).await;
    must(
        &mut c,
        "CREATE TABLE t2 (id INT PRIMARY KEY, a INT, KEY ka (a))",
    )
    .await;
    fill(
        &mut c,
        "t2",
        0,
        ROWS,
        |i| if i % 2 == 1 { 100 } else { i % 10 },
    )
    .await;
    drop(c);
    for &n in &others {
        let s = until_in(&gw[&n].0, "t2", "a = 100", 5_000..=15_000).await;
        println!("gw{n} (follower), inserts only: statistics after {s:?} s");
        assert!(
            s.is_some(),
            "gw{n}: no statistics from inserts alone within {BOUND:?}"
        );
    }
    let mut c = conn(&gw[&a].0, None).await;
    must(&mut c, "DROP DATABASE stats_auto").await;
}
