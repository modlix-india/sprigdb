//! Table sizes for the AI digests and the DBA tools: the engine node's
//! `CatalogPeer.TableSizes` answers on every replica of a tenant's unit, a
//! follower included, and after a leader change; the estimates are
//! compared with exact counts, and the controller's digest gets them.
//!
//! Needs the local stack of `tools/live/stack.sh` with one or three
//! gateways and a tenant made by `stack.sh tenant`:
//!
//! ```sh
//! SPRIGDB_ENGINE_INSECURE_CLUSTER=true tools/live/stack.sh up 3   # or: up 1
//! tools/live/stack.sh tenant live
//! eval "$(tools/live/stack.sh env live | sed 's/^/export /')"
//! export SPRIG_LIVE_STACK=tools/live/stack.sh
//! export SPRIG_LIVE_TENANT_ID=$(tools/live/stack.sh ctl -o json tenant show live | jq .tenant_id)
//! export SPRIG_LIVE_PEER_BASE=$SPRIG_LIVE_PORT      # peer of gateway n: base + 100 n + 3
//! cargo test -p sprig-gateway --test ai_sizes_live -- --ignored --test-threads 1 --nocapture
//! ```
//!
//! `SPRIG_LIVE_SIZES_ROWS` sets the table's rows (default 100,000). Works in
//! the database `aisizes`, dropped at the end. Prints the numbers it
//! measured (accuracy, freshness, call times) as `sizes:` lines.

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::too_many_lines,
    clippy::print_stdout,
    clippy::cast_precision_loss,
    clippy::cast_possible_wrap,
    clippy::cast_sign_loss,
    clippy::similar_names,
    clippy::many_single_char_names,
    clippy::type_complexity,
    missing_docs
)]

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::{Duration, Instant};

use mysql_async::prelude::Queryable;
use mysql_async::{Conn, OptsBuilder, SslOpts};
use serde_json::Value;
use sprig_ai::digest::DigestStore;
use sprig_catalog::records::remote::RemoteRecords;
use sprig_catalog::records::{RecordStore, TableSize, TableSizes};
use sprig_common::ids::TenantId;
use tokio::io::{AsyncReadExt, AsyncWriteExt};

fn var(k: &str) -> String {
    std::env::var(k).unwrap_or_else(|_| {
        panic!("{k} is not set (a live test: see this file's docs and tools/live/README.md)")
    })
}

/// Gateway n's (MySQL, HTTP, peer) addresses, for the gateways the
/// environment names (1, or 1 to 3).
fn gateways() -> BTreeMap<u64, (String, String, String)> {
    let base: u64 = var("SPRIG_LIVE_PEER_BASE").parse().unwrap();
    (1..=3u64)
        .filter_map(|n| {
            Some((
                n,
                (
                    std::env::var(format!("SPRIG_LIVE_GW{n}_MYSQL")).ok()?,
                    std::env::var(format!("SPRIG_LIVE_GW{n}_HTTP")).ok()?,
                    format!("127.0.0.1:{}", base + 100 * n + 3),
                ),
            ))
        })
        .collect()
}

/// The address and database of the last connection made, so a statement
/// that fails (the unit's leadership moved under the VM's load: the
/// session is closed) reconnects and runs again.
static LAST: std::sync::Mutex<Option<(String, Option<String>)>> = std::sync::Mutex::new(None);

async fn conn(addr: &str, db: Option<&str>) -> Conn {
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
    *LAST.lock().unwrap() = Some((addr.to_owned(), db.map(str::to_owned)));
    let mut last = None;
    for _ in 0..30 {
        match Conn::new(opts.clone()).await {
            Ok(c) => return c,
            Err(e) => {
                println!("sizes: connect to {addr} failed, again in 1 s: {e}");
                last = Some(e);
                tokio::time::sleep(Duration::from_secs(1)).await;
            }
        }
    }
    panic!("no connection to {addr}: {last:?}");
}

/// Runs `q`; on an error, reconnects (same gateway and database) and runs it
/// again, up to 10 times. Writes are written to be repeatable.
async fn must(c: &mut Conn, q: &str) {
    for attempt in 0..10 {
        match c.query_drop(q).await {
            Ok(()) => {
                if let Some(db) = q.strip_prefix("USE ")
                    && let Some(l) = LAST.lock().unwrap().as_mut()
                {
                    l.1 = Some(db.trim().to_owned());
                }
                return;
            }
            Err(e) if attempt < 9 => {
                let head: String = q.chars().take(60).collect();
                println!("sizes: retrying `{head}`: {e}");
                tokio::time::sleep(Duration::from_secs(1)).await;
                let (addr, db) = LAST.lock().unwrap().clone().unwrap();
                *c = conn(&addr, db.as_deref()).await;
            }
            Err(e) => panic!("{q}: {e}"),
        }
    }
}

async fn count(c: &mut Conn, table: &str) -> u64 {
    for _ in 0..10 {
        match c
            .query_first::<u64, _>(format!("SELECT COUNT(*) FROM {table}"))
            .await
        {
            Ok(Some(n)) => return n,
            r => {
                println!("sizes: retrying COUNT: {r:?}");
                tokio::time::sleep(Duration::from_secs(1)).await;
                let (addr, db) = LAST.lock().unwrap().clone().unwrap();
                *c = conn(&addr, db.as_deref()).await;
            }
        }
    }
    panic!("COUNT(*) FROM {table} kept failing");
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

/// The gateway among `up` that leads `unit` (gateway 1 on one node).
async fn current_leader(
    gw: &BTreeMap<u64, (String, String, String)>,
    unit: u64,
    up: &[u64],
) -> Option<u64> {
    if gw.len() == 1 {
        return Some(1);
    }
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

/// `SPRIG_LIVE_STACK <cmd> <what>`.
fn stack(cmd: &str, what: &str) {
    let script = var("SPRIG_LIVE_STACK");
    let ok = std::process::Command::new(&script)
        .args([cmd, what])
        .status()
        .unwrap()
        .success();
    assert!(ok, "{script} {cmd} {what}");
}

/// The object ids of `db`'s tables `names`, from the catalog records.
async fn objects(
    records: Arc<dyn RecordStore>,
    tenant: TenantId,
    db: &str,
) -> BTreeMap<String, u32> {
    let snap = sprig_catalog::store::rec::CoreReader::new(records, tenant)
        .snapshot()
        .await
        .unwrap();
    let dbid = snap
        .databases
        .iter()
        .find(|d| d.name == db && d.state == sprig_catalog::store::DbState::Active)
        .map(|d| d.db_id)
        .expect("the database");
    snap.objects
        .iter()
        .filter(|o| o.db_id == dbid)
        .map(|o| (o.name.clone(), u32::try_from(o.object_id.0).unwrap()))
        .collect()
}

/// Sizes of `objects` from gateway `n`'s peer listener, and the call's time.
async fn sizes_at(peer: &str, tenant: TenantId, objects: &[u32]) -> (TableSizes, Duration) {
    let r = RemoteRecords::at(peer.to_owned(), None);
    // The first call opens the connection: time the second.
    let _ = r.table_sizes(tenant, objects).await;
    let t0 = Instant::now();
    let s = r.table_sizes(tenant, objects).await.unwrap().unwrap();
    (s, t0.elapsed())
}

fn one(s: &TableSizes, object: u32) -> TableSize {
    s.tables
        .iter()
        .find(|t| t.object == object)
        .cloned()
        .expect("the table's size")
}

fn err_pct(est: u64, exact: u64) -> f64 {
    if exact == 0 {
        return if est == 0 { 0.0 } else { 100.0 };
    }
    (est as f64 - exact as f64) / exact as f64 * 100.0
}

/// Prints and returns each node's view of table `object` against `exact` rows.
async fn report(
    what: &str,
    gw: &BTreeMap<u64, (String, String, String)>,
    up: &[u64],
    tenant: TenantId,
    object: u32,
    exact: u64,
) -> BTreeMap<u64, TableSizes> {
    let mut out = BTreeMap::new();
    for &n in up {
        let (s, took) = sizes_at(&gw[&n].2, tenant, &[object]).await;
        let t = one(&s, object);
        println!(
            "sizes: {what}: gw{n} (node {}, leader {}): rows {} ({}, {:+.1}% vs exact {exact}), data {} B, index {} B, stats_at_ms {}, call {:.2} ms",
            s.node,
            s.leader,
            t.rows,
            t.rows_from,
            err_pct(t.rows, exact),
            t.data_bytes,
            t.index_bytes,
            t.stats_at_ms,
            took.as_secs_f64() * 1000.0
        );
        out.insert(n, s);
    }
    out
}

async fn insert(c: &mut Conn, from: u64, to: u64) {
    let mut i = from;
    while i < to {
        let end = (i + 2_000).min(to);
        let vals: Vec<String> = (i..end)
            .map(|k| {
                format!(
                    "({k}, {}, 'row {k} of the sizes test, padding padding')",
                    k % 977
                )
            })
            .collect();
        must(
            c,
            &format!("INSERT IGNORE INTO t (id, a, s) VALUES {}", vals.join(", ")),
        )
        .await;
        i = end;
    }
}

/// Sizes on every replica, accurate after ANALYZE, fresh on the leader
/// after writes, and answered again after the leader stops; the digest
/// lists them.
#[ignore = "live: needs SPRIG_LIVE_STACK, SPRIG_LIVE_TENANT_ID, SPRIG_LIVE_PEER_BASE, SPRIG_LIVE_TENANT, SPRIG_LIVE_USER, SPRIG_LIVE_PASSWORD, SPRIG_LIVE_GW1(..3)_MYSQL/_HTTP; tools/live/README.md"]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn sizes_on_every_replica_and_after_a_leader_change() {
    let gw = gateways();
    let all: Vec<u64> = gw.keys().copied().collect();
    let tenant = TenantId(var("SPRIG_LIVE_TENANT_ID").parse().unwrap());
    let rows: u64 = std::env::var("SPRIG_LIVE_SIZES_ROWS")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(100_000);
    let leader = current_leader(&gw, tenant.0, &all).await.expect("a leader");
    let mut c = conn(&gw[&leader].0, None).await;
    must(&mut c, "DROP DATABASE IF EXISTS aisizes").await;
    must(&mut c, "CREATE DATABASE aisizes").await;
    must(&mut c, "USE aisizes").await;
    must(
        &mut c,
        "CREATE TABLE t (id INT PRIMARY KEY, a INT, s VARCHAR(100), KEY ka (a))",
    )
    .await;
    must(
        &mut c,
        "CREATE TABLE small (id INT PRIMARY KEY, v VARCHAR(20))",
    )
    .await;
    must(
        &mut c,
        "INSERT INTO small VALUES (1, 'one'), (2, 'two'), (3, 'three')",
    )
    .await;
    let t0 = Instant::now();
    insert(&mut c, 0, rows).await;
    println!(
        "sizes: loaded {rows} rows in {:.1} s ({} nodes, leader gw{leader})",
        t0.elapsed().as_secs_f64(),
        all.len()
    );
    let records: Arc<dyn RecordStore> = Arc::new(RemoteRecords::at(gw[&leader].2.clone(), None));
    let ids = objects(Arc::clone(&records), tenant, "aisizes").await;
    let (t, small) = (ids["t"], ids["small"]);
    tokio::time::sleep(Duration::from_secs(2)).await;

    // 1. Before any statistics: small is counted, t is a lower bound
    //    (unless automatic statistics already ran).
    let exact = count(&mut c, "t").await;
    assert_eq!(exact, rows);
    let s = report("before ANALYZE", &gw, &all, tenant, t, exact).await;
    for (n, v) in &s {
        let x = one(v, t);
        assert!(x.data_bytes > 0, "gw{n} {x:?}");
        assert!(x.index_bytes > 0, "gw{n} {x:?}");
    }
    let (sm, _) = sizes_at(&gw[&leader].2, tenant, &[small]).await;
    assert_eq!(one(&sm, small).rows, 3, "{sm:?}");
    assert_eq!(one(&sm, small).rows_from, "count");

    // 2. After ANALYZE: every replica reads the statistics record.
    must(&mut c, "ANALYZE TABLE t").await;
    tokio::time::sleep(Duration::from_secs(2)).await;
    let s = report("after ANALYZE", &gw, &all, tenant, t, exact).await;
    for (n, v) in &s {
        let x = one(v, t);
        assert!(x.rows_from.starts_with("stats"), "gw{n} {x:?}");
        assert!(
            err_pct(x.rows, exact).abs() <= 1.0,
            "gw{n} {x:?} vs {exact}"
        );
    }

    // 3. Writes after the statistics: every replica, the leader too, adds
    //    the committed writes it applied since (per table, SE665), or reads
    //    statistics taken again on their own: the count follows the table.
    let more = rows / 5;
    insert(&mut c, rows, rows + more).await;
    must(&mut c, &format!("DELETE FROM t WHERE id < {}", rows / 20)).await;
    let exact = count(&mut c, "t").await;
    tokio::time::sleep(Duration::from_secs(1)).await;
    let s = report("after +20% / -5% writes", &gw, &all, tenant, t, exact).await;
    for (n, v) in &s {
        let x = one(v, t);
        assert!(x.rows_from.starts_with("stats"), "gw{n} {x:?}");
        assert!(
            err_pct(x.rows, exact).abs() <= 1.0,
            "gw{n}: the writes counted {x:?} vs {exact}"
        );
    }

    // 4. A planner read may ask for an automatic refresh (the changes
    //    passed 10%): how long until a follower sees new statistics, if at
    //    all (the engine's rule, measured here, not asserted). Then
    //    ANALYZE: every replica converges on the new record.
    let _: Vec<(i64, u64)> = c
        .query("SELECT a, COUNT(*) FROM t WHERE a < 10 GROUP BY a ORDER BY a")
        .await
        .unwrap_or_default();
    let last = all[all.len() - 1];
    let t1 = Instant::now();
    let refreshed = loop {
        tokio::time::sleep(Duration::from_millis(500)).await;
        let (s, _) = sizes_at(&gw[&last].2, tenant, &[t]).await;
        let x = one(&s, t);
        if err_pct(x.rows, exact).abs() <= 1.0 {
            break Some(t1.elapsed());
        }
        if t1.elapsed() > Duration::from_secs(30) {
            break None;
        }
    };
    match refreshed {
        Some(d) => println!(
            "sizes: automatic statistics seen on gw{last} {:.1} s after a planner read",
            d.as_secs_f64()
        ),
        None => println!(
            "sizes: no automatic statistics refresh seen on gw{last} within 30 s of a planner read"
        ),
    }
    let t1 = Instant::now();
    must(&mut c, "ANALYZE TABLE t").await;
    let analyze = t1.elapsed();
    let mut seen = BTreeMap::new();
    while seen.len() < all.len() && t1.elapsed() < Duration::from_secs(30) {
        for &n in &all {
            if seen.contains_key(&n) {
                continue;
            }
            let (s, _) = sizes_at(&gw[&n].2, tenant, &[t]).await;
            if err_pct(one(&s, t).rows, exact).abs() <= 1.0 {
                seen.insert(n, t1.elapsed());
            }
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    println!(
        "sizes: ANALYZE took {:.0} ms; new statistics seen at {:?}",
        analyze.as_secs_f64() * 1000.0,
        seen.iter()
            .map(|(n, d)| format!("gw{n} {:.0} ms", d.as_secs_f64() * 1000.0))
            .collect::<Vec<_>>()
    );
    let s = report("after ANALYZE again", &gw, &all, tenant, t, exact).await;
    for (n, v) in &s {
        let x = one(v, t);
        assert!(
            err_pct(x.rows, exact).abs() <= 1.0,
            "gw{n} {x:?} vs {exact}"
        );
    }

    // What information_schema.TABLES shows today (not changed here), and
    // what it costs.
    for _ in 0..2 {
        let t3 = Instant::now();
        let r: Vec<(String, Option<u64>, Option<u64>, Option<u64>)> = c
            .query(
                "SELECT TABLE_NAME, TABLE_ROWS, DATA_LENGTH, INDEX_LENGTH FROM information_schema.TABLES \
                 WHERE TABLE_SCHEMA = 'aisizes' ORDER BY TABLE_NAME",
            )
            .await
            .unwrap_or_default();
        println!(
            "sizes: information_schema.TABLES (TABLE_ROWS, DATA_LENGTH, INDEX_LENGTH) took {:.1} ms: {r:?}",
            t3.elapsed().as_secs_f64() * 1000.0
        );
    }
    let t3 = Instant::now();
    let _: Vec<(String,)> = c
        .query("SELECT TABLE_NAME FROM information_schema.TABLES WHERE TABLE_SCHEMA = 'aisizes'")
        .await
        .unwrap_or_default();
    println!(
        "sizes: information_schema.TABLES without TABLE_ROWS took {:.1} ms",
        t3.elapsed().as_secs_f64() * 1000.0
    );

    // 5. The digest's path: the controller's records (unit-routed, any
    //    replica) read the same sizes.
    let dc: Arc<dyn RecordStore> = Arc::new(RemoteRecords::at(gw[&all[0]].2.clone(), None));
    let got = dc.table_sizes(tenant, &[t, small]).await.unwrap().unwrap();
    assert_eq!(got.tables.len(), 2, "{got:?}");
    drop(c);

    // 6. A leader change: the old leader stops; the new one answers.
    if all.len() >= 3 {
        let leader = current_leader(&gw, tenant.0, &all).await.expect("a leader");
        stack("stop", &format!("gw{leader}"));
        let rest: Vec<u64> = all.iter().copied().filter(|n| *n != leader).collect();
        let t2 = Instant::now();
        let b = loop {
            if let Some(b) = current_leader(&gw, tenant.0, &rest).await {
                break b;
            }
            assert!(
                t2.elapsed() < Duration::from_secs(30),
                "no new leader in 30 s"
            );
            tokio::time::sleep(Duration::from_millis(500)).await;
        };
        println!(
            "sizes: gw{leader} stopped; gw{b} leads after {:.1} s",
            t2.elapsed().as_secs_f64()
        );
        let mut c = conn(&gw[&b].0, Some("aisizes")).await;
        let s = report("after the leader change", &gw, &rest, tenant, t, exact).await;
        for (n, v) in &s {
            let x = one(v, t);
            assert!(
                err_pct(x.rows, exact).abs() <= 2.0,
                "gw{n} {x:?} vs {exact}"
            );
        }
        assert!(s[&b].leader, "{:?}", s[&b]);
        insert(&mut c, rows + more, rows + more + 5_000).await;
        let exact = count(&mut c, "t").await;
        let s = report("new leader, +5,000 rows", &gw, &rest, tenant, t, exact).await;
        // A new leader adds only the writes it counted after it first read
        // the statistics record (here: none of these 5,000, ~4%); the
        // statistics' own refresh rule (10% changed) bounds the error.
        let x = one(&s[&b], t);
        assert!(
            err_pct(x.rows, exact).abs() <= 10.0,
            "the new leader {x:?} vs {exact}"
        );
        // A node's answer while another is down, through the unit-routed
        // client that starts at the stopped node.
        let routed = RemoteRecords::at(gw[&leader].2.clone(), None);
        assert!(routed.table_sizes(tenant, &[t]).await.is_err());
        drop(c);
        stack("start", &format!("gw{leader}"));
    }
    let mut c = conn(&gw[&all[0]].0, None).await;
    must(&mut c, "DROP DATABASE aisizes").await;
}

/// The controller's digest lists the tables' sizes (not "table sizes"
/// under missing). Restarts the controller so the digest loop looks at the
/// tenant at once.
#[ignore = "live: as above; restarts the stack's controller"]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_digest_lists_table_sizes() {
    let gw = gateways();
    let all: Vec<u64> = gw.keys().copied().collect();
    let tenant = TenantId(var("SPRIG_LIVE_TENANT_ID").parse().unwrap());
    let leader = current_leader(&gw, tenant.0, &all).await.expect("a leader");
    let mut c = conn(&gw[&leader].0, None).await;
    must(&mut c, "DROP DATABASE IF EXISTS aisizes_d").await;
    must(&mut c, "CREATE DATABASE aisizes_d").await;
    must(&mut c, "USE aisizes_d").await;
    must(
        &mut c,
        "CREATE TABLE orders (id INT PRIMARY KEY, total INT)",
    )
    .await;
    let vals: Vec<String> = (0..5_000).map(|k| format!("({k}, {})", k % 100)).collect();
    must(
        &mut c,
        &format!("INSERT IGNORE INTO orders VALUES {}", vals.join(", ")),
    )
    .await;
    must(&mut c, "ANALYZE TABLE orders").await;
    must(
        &mut c,
        "ALTER TENANT SPRIG SET (ai.enabled = TRUE, ai.digest = 'daily')",
    )
    .await;
    let records: Arc<dyn RecordStore> = Arc::new(RemoteRecords::at(gw[&leader].2.clone(), None));
    let store = sprig_ai::digest::RecDigests::new(Arc::clone(&records), tenant);
    // Yesterday's digest may exist from an earlier run: start clean is not
    // possible (records), so a digest built before this run is reported
    // and the test reads whichever is newest after the restart.
    let before = store.list(1).await.unwrap().first().map(|d| d.id);
    stack("stop", "controller");
    stack("start", "controller");
    let t0 = Instant::now();
    let d = loop {
        if let Some(d) = store.list(1).await.unwrap().into_iter().next()
            && Some(d.id) != before
        {
            break d;
        }
        assert!(
            t0.elapsed() < Duration::from_secs(120) || before.is_some(),
            "no digest in 120 s"
        );
        if t0.elapsed() >= Duration::from_secs(120) {
            break store.list(1).await.unwrap().remove(0);
        }
        tokio::time::sleep(Duration::from_secs(1)).await;
    };
    println!(
        "sizes: digest {} after {:.1} s: volumes {:?}, missing {:?}",
        d.id,
        t0.elapsed().as_secs_f64(),
        d.facts
            .volumes
            .iter()
            .map(|v| format!("{}.{} {} rows {} B", v.db, v.table, v.rows, v.bytes))
            .collect::<Vec<_>>(),
        d.facts.missing
    );
    let v = d
        .facts
        .volumes
        .iter()
        .find(|v| v.db == "aisizes_d" && v.table == "orders")
        .expect("orders in the digest's volumes");
    assert_eq!(v.rows, 5_000);
    assert!(v.bytes > 0);
    assert!(
        !d.facts.missing.iter().any(|m| m.starts_with("table sizes")),
        "{:?}",
        d.facts.missing
    );
    must(&mut c, "ALTER TENANT SPRIG SET (ai.digest = 'off')").await;
    must(&mut c, "DROP DATABASE aisizes_d").await;
}
