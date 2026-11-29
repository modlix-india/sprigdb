//! `ALTER TABLE ... ADD COLUMN` on a cluster of replicated gateways: a new
//! column (with a default, or `VIRTUAL` generated) writes no row and reads
//! the same on every node, after the leader is killed in the middle of a
//! change that copies the rows, and after every gateway restarts.
//!
//! Needs the local stack of `tools/live/stack.sh` with three gateways and
//! a tenant made by `stack.sh tenant`:
//!
//! ```sh
//! SPRIGDB_ENGINE_INSECURE_CLUSTER=true tools/live/stack.sh up 3
//! tools/live/stack.sh tenant live
//! eval "$(tools/live/stack.sh env live | sed 's/^/export /')"
//! export SPRIG_LIVE_STACK=tools/live/stack.sh
//! export SPRIG_LIVE_TENANT_ID=$(tools/live/stack.sh ctl -o json tenant show live | jq .tenant_id)
//! cargo test -p sprig-gateway --test alter_instant_live -- --ignored --test-threads 1
//! ```
//!
//! The variables are `stack.sh env`'s (`SPRIG_LIVE_USER`,
//! `SPRIG_LIVE_PASSWORD`, `SPRIG_LIVE_GW<n>_MYSQL` / `_HTTP` for gateways 1
//! to 3), `SPRIG_LIVE_STACK` (the script that kills and starts one
//! gateway) and `SPRIG_LIVE_TENANT_ID` (the tenant's id, which is its
//! unit's). Works in the database `alter_inst`, dropped at the end.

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

const ROWS: i64 = 30_000;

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

/// `SPRIG_LIVE_STACK <cmd> gw<n>`.
fn stack(cmd: &str, n: u64) {
    let script = var("SPRIG_LIVE_STACK");
    let ok = std::process::Command::new(&script)
        .args([cmd, &format!("gw{n}")])
        .status()
        .unwrap()
        .success();
    assert!(ok, "{script} {cmd} gw{n}");
}

/// (rows, rows whose `v` is its expression, rows whose `p` is 5, rows whose
/// `s` is `n + 1` or -1 without `s`) as gateway `addr` answers, asked
/// again while the cluster settles (up to 60 s) until it is `want`.
async fn check(addr: &str, with_s: bool, want: (i64, i64, i64, i64)) -> (i64, i64, i64, i64) {
    let q = if with_s {
        "SELECT COUNT(*), SUM(v = CONCAT(body, '#', n)), SUM(p = 5), SUM(s = n + 1) FROM t"
    } else {
        "SELECT COUNT(*), SUM(v = CONCAT(body, '#', n)), SUM(p = 5), -1 FROM t"
    };
    let t0 = Instant::now();
    loop {
        let r = async {
            let mut c = try_conn(addr, Some("alter_inst")).await.ok()?;
            c.query_first::<(i64, i64, i64, i64), _>(q)
                .await
                .ok()
                .flatten()
        }
        .await;
        if r == Some(want) {
            return want;
        }
        if t0.elapsed() > Duration::from_secs(60) {
            return r.unwrap_or((-9, -9, -9, -9));
        }
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
}

async fn has_column(addr: &str, col: &str) -> bool {
    let mut c = conn(addr, Some("alter_inst")).await;
    let cols: Vec<String> = c
        .query("SELECT COLUMN_NAME FROM information_schema.COLUMNS WHERE TABLE_SCHEMA = 'alter_inst' AND TABLE_NAME = 't'")
        .await
        .unwrap();
    cols.iter().any(|c| c == col)
}

#[ignore = "live: needs SPRIG_LIVE_STACK, SPRIG_LIVE_TENANT_ID, SPRIG_LIVE_USER, SPRIG_LIVE_PASSWORD, SPRIG_LIVE_GW1..3_MYSQL/_HTTP; tools/live/README.md"]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn added_columns_replicate_through_a_leader_change_and_restarts() {
    let gw = gateways();
    let all = [1u64, 2, 3];
    let unit: u64 = var("SPRIG_LIVE_TENANT_ID").parse().unwrap();
    let a = leader_among(&gw, unit, &all).await;
    let mut c = conn(&gw[&a].0, None).await;
    must(&mut c, "DROP DATABASE IF EXISTS alter_inst").await;
    must(&mut c, "CREATE DATABASE alter_inst").await;
    must(&mut c, "USE alter_inst").await;
    must(
        &mut c,
        "CREATE TABLE t (id INT PRIMARY KEY, body TEXT, n INT NOT NULL)",
    )
    .await;
    for start in (0..ROWS).step_by(1000) {
        let vals: Vec<String> = (start..start + 1000)
            .map(|i| format!("({i}, 'row number {i}', {})", i % 97))
            .collect();
        must(&mut c, &format!("INSERT INTO t VALUES {}", vals.join(", "))).await;
    }
    // Two columns that copy no row.
    let t0 = Instant::now();
    must(&mut c, "ALTER TABLE t ADD COLUMN p INT NOT NULL DEFAULT 5").await;
    must(
        &mut c,
        "ALTER TABLE t ADD COLUMN v MEDIUMTEXT GENERATED ALWAYS AS (CONCAT(body, '#', n)) VIRTUAL INVISIBLE, ALGORITHM=INSTANT",
    )
    .await;
    let took = t0.elapsed();
    println!("two instant ADD COLUMNs on {ROWS} rows: {took:?}");
    for n in all {
        let want = (ROWS, ROWS, ROWS, -1);
        assert_eq!(check(&gw[&n].0, false, want).await, want, "gw{n}");
    }
    // A change that copies every row, with its leader killed meanwhile.
    let addr = gw[&a].0.clone();
    let alter = tokio::spawn(async move {
        let mut c = conn(&addr, Some("alter_inst")).await;
        c.query_drop("ALTER TABLE t ADD COLUMN s INT GENERATED ALWAYS AS (n + 1) STORED")
            .await
    });
    tokio::time::sleep(Duration::from_millis(400)).await;
    stack("kill", a);
    let outcome = alter.await.unwrap();
    println!("the copying ALTER with its leader killed: {outcome:?}");
    let rest: Vec<u64> = all.iter().copied().filter(|n| *n != a).collect();
    let b = leader_among(&gw, unit, &rest).await;
    // Whatever the client heard, the table is whole: the column is there
    // with every row's value, or not there at all.
    let with_s = has_column(&gw[&b].0, "s").await;
    let want_s = if with_s { ROWS } else { -1 };
    for &n in &rest {
        let want = (ROWS, ROWS, ROWS, want_s);
        assert_eq!(
            check(&gw[&n].0, with_s, want).await,
            want,
            "gw{n} after the kill"
        );
    }
    // The killed node back (a new process: its old job is then known to be
    // abandoned); the copying change again, while the old job is resolved
    // (39071 "another DDL statement is running ...; retry").
    stack("start", a);
    if !with_s {
        let t0 = Instant::now();
        loop {
            let b = leader_among(&gw, unit, &all).await;
            let mut c = conn(&gw[&b].0, Some("alter_inst")).await;
            match c
                .query_drop("ALTER TABLE t ADD COLUMN s INT GENERATED ALWAYS AS (n + 1) STORED")
                .await
            {
                Ok(()) => break,
                Err(e)
                    if e.to_string().contains("39071")
                        && t0.elapsed() < Duration::from_secs(300) =>
                {
                    tokio::time::sleep(Duration::from_secs(2)).await;
                }
                Err(e) => panic!("the copying ALTER again: {e}"),
            }
        }
        println!(
            "the copying ALTER again took {:?} (the old job resolved)",
            t0.elapsed()
        );
        // The dead node's job is resolved by the waiting statement once the
        // node's process key is gone and the job is old enough.
        assert!(
            t0.elapsed() < Duration::from_secs(120),
            "the dead leader's job held the table for {:?}",
            t0.elapsed()
        );
    }
    // Rows written after: the new columns stored.
    let mut c = conn(&gw[&b].0, Some("alter_inst")).await;
    must(
        &mut c,
        &format!("INSERT INTO t (id, body, n) VALUES ({ROWS}, 'late row', 3)"),
    )
    .await;
    must(&mut c, "UPDATE t SET n = n + 1 WHERE id < 100").await;
    drop(c);
    // Every gateway restarted, one at a time.
    for n in all {
        stack("kill", n);
        stack("start", n);
    }
    let up = leader_among(&gw, unit, &all).await;
    println!("leader after the restarts: gw{up}");
    for n in all {
        let want = (ROWS + 1, ROWS + 1, ROWS + 1, ROWS + 1);
        assert_eq!(
            check(&gw[&n].0, true, want).await,
            want,
            "gw{n} after the restarts"
        );
    }
    let mut c = conn(&gw[&up].0, Some("alter_inst")).await;
    must(&mut c, "DROP DATABASE alter_inst").await;
}
