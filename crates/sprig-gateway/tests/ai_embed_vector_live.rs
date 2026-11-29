//! Embedded columns on the `VECTOR(n)` type: a column an older build
//! stored as `VARBINARY(4n)` switched in place, then `VECTOR INDEX`,
//! `VEC_DISTANCE` and the graph path on it, a new generation that keeps
//! the index, new declarations, and retrieval's chunk tables on the graph.
//!
//! Needs the local stack of `tools/live/stack.sh` (the bundled embedding
//! model where the gateways find it) and a tenant made by `stack.sh
//! tenant`. The tests run in order, with the gateways changing binaries in
//! between:
//!
//! ```sh
//! # an older build (embedded columns stored as VARBINARY(4n)):
//! cargo test -p sprig-gateway --test ai_embed_vector_live -- --ignored --exact old_build_declares_a_binary_column
//! tools/live/stack.sh kill gw1     # every gateway; then start them on this build
//! cargo test ... -- --ignored --exact the_column_is_switched_in_place_and_indexed
//! cargo test ... -- --ignored --exact columns_it_cannot_switch_are_left_as_they_were
//! cargo test ... -- --ignored --exact index_changes_during_a_new_generation_are_kept
//! # with a local alias of 768 dimensions in ai.embedding_models (SPRIG_TEST_VS_E5):
//! cargo test ... -- --ignored --exact a_local_alias_of_other_dimensions_is_refused
//! cargo test ... -- --ignored --exact a_type_change_into_vector_sends_no_row_events
//! cargo test ... -- --ignored --exact retrieve_reads_the_chunk_tables_graph
//! cargo test ... -- --ignored --exact the_graph_follows_a_leader_change      # three gateways only
//! cargo test ... -- --ignored --exact drop_the_test_databases
//! ```
//!
//! Variables: `stack.sh env`'s (`SPRIG_LIVE_USER`, `SPRIG_LIVE_PASSWORD`,
//! `SPRIG_LIVE_GW<n>_MARIADB` / `_HTTP`),
//! `SPRIG_LIVE_STACK` (the script that stops and starts one gateway) and
//! `SPRIG_LIVE_TENANT_ID`. Works in the databases `aivs` and `aivs_feed`.
//! With `SPRIG_TEST_VS_E5=1` the older build also declares a column with
//! the alias `local:e5` (provider `local`, 768 dimensions), which must be in
//! `ai.embedding_models` for that step only (this build refuses it).

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::too_many_lines,
    clippy::print_stdout,
    clippy::cast_precision_loss,
    clippy::many_single_char_names,
    missing_docs
)]

use std::collections::BTreeMap;
use std::time::{Duration, Instant};

use mysql_async::prelude::Queryable;
use mysql_async::{Conn, OptsBuilder, Row, SslOpts};
use serde_json::Value;
use tokio::io::{AsyncReadExt, AsyncWriteExt};

const DB: &str = "aivs";
/// Rows of `aivs.doc`.
const ROWS: i32 = 1000;
const MODEL: &str = "local:bge-small";

fn var(k: &str) -> String {
    std::env::var(k).unwrap_or_else(|_| {
        panic!("{k} is not set (a live test: see this file's docs and tools/live/README.md)")
    })
}

fn opts(addr: &str, db: Option<&str>) -> OptsBuilder {
    let (host, port) = addr.rsplit_once(':').unwrap();
    OptsBuilder::default()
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
        ))
}

async fn conn(addr: &str, db: Option<&str>) -> Conn {
    Conn::new(opts(addr, db)).await.unwrap()
}

async fn must(c: &mut Conn, q: &str) {
    c.query_drop(q).await.unwrap_or_else(|e| panic!("{q}: {e}"));
}

async fn fails(c: &mut Conn, q: &str) -> (u16, String) {
    match c.query_drop(q).await {
        Ok(()) => panic!("{q}: succeeded"),
        Err(mysql_async::Error::Server(e)) => (e.code, e.message),
        Err(e) => panic!("{q}: {e}"),
    }
}

async fn count(c: &mut Conn, q: &str) -> i64 {
    c.query_first::<Option<i64>, _>(q)
        .await
        .unwrap_or_else(|e| panic!("{q}: {e}"))
        .flatten()
        .unwrap_or(-1)
}

async fn text(c: &mut Conn, q: &str) -> Option<String> {
    c.query_first::<Option<String>, _>(q)
        .await
        .unwrap_or_else(|e| panic!("{q}: {e}"))
        .flatten()
}

/// The gateways: number -> (MariaDB port's address, HTTP address).
fn gateways() -> BTreeMap<u64, (String, String)> {
    (1..=5u64)
        .filter_map(|n| {
            let m = std::env::var(format!("SPRIG_LIVE_GW{n}_MARIADB")).ok()?;
            let h = std::env::var(format!("SPRIG_LIVE_GW{n}_HTTP")).unwrap_or_default();
            Some((n, (m, h)))
        })
        .collect()
}

/// The gateway among `up` that leads `unit`.
async fn current_leader(
    gw: &BTreeMap<u64, (String, String)>,
    unit: u64,
    up: &[u64],
) -> Option<u64> {
    for &n in up {
        let Ok(mut s) = tokio::net::TcpStream::connect(&gw[&n].1).await else {
            continue;
        };
        let req = format!(
            "GET /admin/v1/engine/units HTTP/1.0\r\nHost: {}\r\n\r\n",
            gw[&n].1
        );
        if s.write_all(req.as_bytes()).await.is_err() {
            continue;
        }
        let mut out = Vec::new();
        let _ = s.read_to_end(&mut out).await;
        let text = String::from_utf8_lossy(&out);
        let body = text.split_once("\r\n\r\n").map_or("", |(_, b)| b);
        let v: Value = serde_json::from_str(body).unwrap_or(Value::Null);
        if v["units"].as_array().is_some_and(|a| {
            a.iter()
                .any(|u| u["unit"].as_u64() == Some(unit) && u["leading"].as_bool() == Some(true))
        }) {
            return Some(n);
        }
    }
    None
}

/// The gateway that leads the tenant (the only one on a single node).
async fn leader() -> u64 {
    let gw = gateways();
    if gw.len() == 1 {
        return 1;
    }
    let t: u64 = var("SPRIG_LIVE_TENANT_ID").parse().unwrap();
    let all: Vec<u64> = gw.keys().copied().collect();
    let until = Instant::now() + Duration::from_secs(30);
    loop {
        if let Some(n) = current_leader(&gw, t, &all).await {
            return n;
        }
        assert!(Instant::now() < until, "no leader");
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
}

fn stack(cmd: &str, n: u64) {
    let script = var("SPRIG_LIVE_STACK");
    let ok = std::process::Command::new(&script)
        .args([cmd, &format!("gw{n}")])
        .status()
        .unwrap()
        .success();
    assert!(ok, "{script} {cmd} gw{n}");
}

/// A note of its own for row `i`: words drawn so that rows differ.
fn body(i: i32) -> String {
    const A: [&str; 10] = [
        "harbour", "orchard", "glacier", "market", "library", "foundry", "meadow", "canyon",
        "station", "vineyard",
    ];
    const B: [&str; 10] = [
        "lanterns",
        "bicycles",
        "violins",
        "tractors",
        "kites",
        "telescopes",
        "teapots",
        "sailboats",
        "drums",
        "clocks",
    ];
    const C: [&str; 10] = [
        "at dawn",
        "in winter",
        "after the storm",
        "during the festival",
        "at night",
        "in spring",
        "before the rain",
        "on market day",
        "in the fog",
        "at harvest",
    ];
    let u = usize::try_from(i).unwrap();
    format!(
        "Note {i}: the {} kept {} {} and counted {} of them.",
        A[u % 10],
        B[(u / 10) % 10],
        C[(u / 100) % 10],
        u % 37
    )
}

async fn insert_rows(c: &mut Conn, table: &str, ids: std::ops::RangeInclusive<i32>) {
    let ids: Vec<i32> = ids.collect();
    for chunk in ids.chunks(200) {
        let vals: Vec<String> = chunk
            .iter()
            .map(|i| format!("({i}, '{}')", body(*i)))
            .collect();
        must(
            c,
            &format!("INSERT INTO {table} (id, body) VALUES {}", vals.join(", ")),
        )
        .await;
    }
}

/// Rows of `table` whose vector isn't the bundled model's of `expr`.
async fn wrong(c: &mut Conn, table: &str, expr: &str) -> i64 {
    count(
        c,
        &format!(
            "SELECT COUNT(*) FROM {table} WHERE emb IS NULL \
             OR COALESCE(VEC_DISTANCE_COSINE(emb, AI_EMBED({expr})), 1) > 0.0001"
        ),
    )
    .await
}

async fn settle(c: &mut Conn, table: &str, expr: &str, secs: u64) -> i64 {
    let until = Instant::now() + Duration::from_secs(secs);
    loop {
        let n = wrong(c, table, expr).await;
        if n == 0 || Instant::now() >= until {
            return n;
        }
        tokio::time::sleep(Duration::from_secs(1)).await;
    }
}

/// `SHOW EMBEDDED COLUMNS FROM aivs`: (table, column, generation, current,
/// state, rows).
async fn show(c: &mut Conn) -> Vec<(String, String, u64, bool, String, u64)> {
    let rows: Vec<Row> = c
        .query(format!("SHOW EMBEDDED COLUMNS FROM {DB}"))
        .await
        .unwrap();
    rows.into_iter()
        .map(|r| {
            let s = |i: usize| -> String {
                r.get_opt::<Option<String>, _>(i)
                    .and_then(Result::ok)
                    .flatten()
                    .unwrap_or_default()
            };
            (
                s(0),
                s(1),
                s(2).parse().unwrap_or(0),
                s(3) == "YES",
                s(6),
                s(7).parse().unwrap_or(0),
            )
        })
        .collect()
}

/// Waits until `table.emb` has only generation `g`, current and ready.
async fn cut_over(c: &mut Conn, table: &str, g: u64, secs: u64) {
    let until = Instant::now() + Duration::from_secs(secs);
    loop {
        let s: Vec<_> = show(c).await.into_iter().filter(|r| r.0 == table).collect();
        if s.len() == 1 && s[0].2 == g && s[0].3 && s[0].4 == "ready" {
            return;
        }
        assert!(
            Instant::now() < until,
            "generation {g} of {table} wasn't cut over in {secs} s: {s:?}"
        );
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
}

async fn column_type(c: &mut Conn, table: &str) -> Option<String> {
    text(
        c,
        &format!(
            "SELECT COLUMN_TYPE FROM information_schema.COLUMNS WHERE TABLE_SCHEMA = '{DB}' \
             AND TABLE_NAME = '{table}' AND COLUMN_NAME = 'emb'"
        ),
    )
    .await
}

/// Row `id`'s vector as a literal.
async fn vector_lit(c: &mut Conn, table: &str, id: i32) -> String {
    let h = text(c, &format!("SELECT HEX(emb) FROM {table} WHERE id = {id}"))
        .await
        .unwrap_or_else(|| panic!("row {id} of {table} has no vector"));
    format!("X'{h}'")
}

/// `EXPLAIN` of the graph query's (type, key).
async fn explain(c: &mut Conn, table: &str, q: &str) -> (String, String) {
    let rows: Vec<Row> = c
        .query(format!(
            "EXPLAIN SELECT id FROM {table} WHERE emb IS NOT NULL ORDER BY VEC_DISTANCE(emb, {q}) LIMIT 10"
        ))
        .await
        .unwrap();
    let r = &rows[0];
    let s = |n: &str| {
        r.get_opt::<Option<String>, _>(n)
            .and_then(Result::ok)
            .flatten()
            .unwrap_or_default()
    };
    (s("type"), s("key"))
}

/// Waits until the graph query on `table` reads index `key` (its graph
/// built).
async fn graph_ready(c: &mut Conn, table: &str, key: &str, q: &str, secs: u64) -> f64 {
    let t0 = Instant::now();
    loop {
        let e = explain(c, table, q).await;
        if e.0 == "index" && e.1 == key {
            return t0.elapsed().as_secs_f64();
        }
        assert!(
            t0.elapsed() < Duration::from_secs(secs),
            "{table}'s graph query isn't on index {key} after {secs} s: {e:?}"
        );
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
}

async fn ids(c: &mut Conn, q: &str) -> Vec<i32> {
    c.query::<i32, _>(q)
        .await
        .unwrap_or_else(|e| panic!("{q}: {e}"))
}

/// Recall@10 of the graph query against the exact order, over the vectors
/// of `queries` (rows of `table`), and the graph's and the exact query's
/// times.
async fn recall(c: &mut Conn, table: &str, queries: &[i32]) -> (f64, f64, f64) {
    let mut hit = 0usize;
    let mut all = 0usize;
    let (mut tg, mut te) = (0f64, 0f64);
    for &id in queries {
        let q = vector_lit(c, table, id).await;
        let t = Instant::now();
        let g = ids(
            c,
            &format!(
                "SELECT id FROM {table} WHERE emb IS NOT NULL ORDER BY VEC_DISTANCE(emb, {q}) LIMIT 10"
            ),
        )
        .await;
        tg += t.elapsed().as_secs_f64();
        let t = Instant::now();
        // `+ 0`: not the graph path's form, so an exact scan.
        let e = ids(
            c,
            &format!(
                "SELECT id FROM {table} WHERE emb IS NOT NULL ORDER BY VEC_DISTANCE_COSINE(emb, {q}) + 0, id LIMIT 10"
            ),
        )
        .await;
        te += t.elapsed().as_secs_f64();
        assert_eq!(
            g.first(),
            Some(&id),
            "row {id} isn't its own nearest: {g:?}"
        );
        hit += g.iter().filter(|x| e.contains(x)).count();
        all += e.len();
    }
    let n = queries.len() as f64;
    (hit as f64 / all as f64, tg / n * 1000.0, te / n * 1000.0)
}

const QUERIES: [i32; 20] = [
    3, 51, 97, 142, 188, 233, 279, 314, 366, 401, 457, 502, 548, 599, 633, 687, 731, 778, 846, 991,
];

/// On the older build: `aivs.doc` with an embedded column (stored as
/// `VARBINARY(4n)`), filled; `aivs.snap` holds each row's vector's MD5.
/// Rows 7 to 56 then get bytes that aren't a vector, and the gateways should be
/// killed at once (the switch sets such bytes to `NULL` and embeds them
/// again).
#[ignore = "live, older build: see this file's docs"]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn old_build_declares_a_binary_column() {
    let gw = gateways();
    let mut c = conn(&gw[&1].0, None).await;
    must(
        &mut c,
        "ALTER TENANT SPRIG SET (ai.functions.enabled = TRUE)",
    )
    .await;
    must(&mut c, &format!("DROP DATABASE IF EXISTS {DB}")).await;
    must(&mut c, &format!("CREATE DATABASE {DB}")).await;
    must(&mut c, &format!("USE {DB}")).await;
    must(
        &mut c,
        &format!(
            "CREATE TABLE doc (id INT PRIMARY KEY, body TEXT, \
             emb VECTOR(384) GENERATED BY EMBEDDING(body) USING MODEL '{MODEL}')"
        ),
    )
    .await;
    insert_rows(&mut c, "doc", 1..=ROWS).await;
    let t0 = Instant::now();
    assert_eq!(settle(&mut c, "doc", "body", 900).await, 0, "not filled");
    println!("{ROWS} rows filled in {:.1} s", t0.elapsed().as_secs_f64());
    assert_eq!(
        column_type(&mut c, "doc").await.as_deref(),
        Some("varbinary(1536)"),
        "not the older build's layout"
    );
    must(&mut c, "CREATE TABLE snap (id INT PRIMARY KEY, m CHAR(32))").await;
    must(&mut c, "INSERT INTO snap SELECT id, MD5(emb) FROM doc").await;
    assert_eq!(
        count(&mut c, "SELECT COUNT(*) FROM snap").await,
        i64::from(ROWS)
    );
    // A table whose every value will be bytes that aren't a vector.
    must(
        &mut c,
        &format!(
            "CREATE TABLE allbad (id INT PRIMARY KEY, body TEXT, \
             emb VECTOR(384) GENERATED BY EMBEDDING(body) USING MODEL '{MODEL}')"
        ),
    )
    .await;
    insert_rows(&mut c, "allbad", 1..=20).await;
    assert_eq!(
        settle(&mut c, "allbad", "body", 300).await,
        0,
        "allbad not filled"
    );
    // A local alias of other dimensions than the bundled model's: the
    // older build stored the bundled model's 384 floats in VARBINARY(3072).
    if std::env::var("SPRIG_TEST_VS_E5").is_ok_and(|v| v == "1") {
        must(
            &mut c,
            "CREATE TABLE mm (id INT PRIMARY KEY, body TEXT, \
             emb VECTOR(768) GENERATED BY EMBEDDING(body) USING MODEL 'local:e5')",
        )
        .await;
        insert_rows(&mut c, "mm", 1..=10).await;
        let t = Instant::now();
        while count(&mut c, "SELECT COUNT(*) FROM mm WHERE LENGTH(emb) = 1536").await < 10 {
            assert!(t.elapsed() < Duration::from_secs(300), "mm not filled");
            tokio::time::sleep(Duration::from_millis(500)).await;
        }
        assert_eq!(
            column_type(&mut c, "mm").await.as_deref(),
            Some("varbinary(3072)")
        );
    }
    // Bytes that aren't a vector, faster than the runner (held to a row a
    // second) gives the rows their vectors back.
    must(
        &mut c,
        "ALTER TENANT SPRIG SET (ai.embedding.rows_per_s = 1)",
    )
    .await;
    must(
        &mut c,
        "UPDATE doc SET emb = X'010203' WHERE id BETWEEN 7 AND 56",
    )
    .await;
    must(&mut c, "UPDATE allbad SET emb = X'010203'").await;
}

/// `table.emb`'s current generation in `SHOW EMBEDDED COLUMNS`: its state
/// and last error.
async fn state_of(c: &mut Conn, table: &str) -> (String, Option<String>) {
    let rows: Vec<Row> = c
        .query(format!("SHOW EMBEDDED COLUMNS FROM {DB} LIKE '{table}'"))
        .await
        .unwrap();
    rows.iter()
        .find(|r| r.get::<String, _>(3).as_deref() == Some("YES"))
        .map(|r| {
            (
                r.get_opt::<Option<String>, _>(6)
                    .and_then(Result::ok)
                    .flatten()
                    .unwrap_or_default(),
                r.get_opt::<Option<String>, _>(9)
                    .and_then(Result::ok)
                    .flatten(),
            )
        })
        .unwrap_or_default()
}

/// On this build, columns the runner must not switch: `allbad.emb`, whose
/// every value is bytes that aren't a vector, stays `VARBINARY` with its
/// values (none set to `NULL`) and fails, saying why; `mm.emb`, of a local
/// alias of 768 dimensions (with `SPRIG_TEST_VS_E5`), stays `VARBINARY`,
/// keeps being filled, and says why it isn't switched.
#[ignore = "live: see this file's docs"]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn columns_it_cannot_switch_are_left_as_they_were() {
    let gw = gateways();
    let mut c = conn(&gw[&leader().await].0, Some(DB)).await;
    let bad = count(&mut c, "SELECT COUNT(*) FROM allbad WHERE emb = X'010203'").await;
    println!("allbad: {bad} of 20 values aren't vectors");
    assert!(
        bad > 2,
        "the older build's runner put back {} vectors",
        20 - bad
    );
    let t = Instant::now();
    let (state, error) = loop {
        let s = state_of(&mut c, "allbad").await;
        if s.0 == "failed" {
            break s;
        }
        assert!(
            t.elapsed() < Duration::from_secs(120),
            "allbad not failed: {s:?}"
        );
        tokio::time::sleep(Duration::from_millis(500)).await;
    };
    println!("allbad: {state}: {error:?}");
    let error = error.unwrap_or_default();
    assert!(
        error.contains("aren't vectors of 384 values") && error.contains("none was set to NULL"),
        "{error}"
    );
    assert_eq!(
        column_type(&mut c, "allbad").await.as_deref(),
        Some("varbinary(1536)")
    );
    assert_eq!(
        count(&mut c, "SELECT COUNT(*) FROM allbad WHERE emb IS NULL").await,
        0
    );
    assert_eq!(
        count(&mut c, "SELECT COUNT(*) FROM allbad WHERE emb = X'010203'").await,
        bad,
        "the refused switch changed values"
    );
    // A while later, still as it was (the round leaves the column alone).
    tokio::time::sleep(Duration::from_secs(5)).await;
    assert_eq!(
        count(&mut c, "SELECT COUNT(*) FROM allbad WHERE emb = X'010203'").await,
        bad
    );
    assert_eq!(state_of(&mut c, "allbad").await.0, "failed");
    if !std::env::var("SPRIG_TEST_VS_E5").is_ok_and(|v| v == "1") {
        return;
    }
    must(
        &mut c,
        "INSERT INTO mm (id, body) VALUES (11, 'a row after the upgrade')",
    )
    .await;
    let t = Instant::now();
    let (state, error) = loop {
        let s = state_of(&mut c, "mm").await;
        let filled = count(&mut c, "SELECT COUNT(*) FROM mm WHERE LENGTH(emb) = 1536").await;
        if filled == 11 && s.1.as_deref().is_some_and(|e| e.contains("384")) {
            break s;
        }
        assert!(
            t.elapsed() < Duration::from_secs(120),
            "mm: {filled} of 11 filled, {s:?}"
        );
        tokio::time::sleep(Duration::from_millis(500)).await;
    };
    println!("mm: {state}: {error:?}");
    assert_ne!(state, "failed");
    assert!(
        error
            .as_deref()
            .is_some_and(|e| e.contains("stays VARBINARY")),
        "{error:?}"
    );
    assert_eq!(
        column_type(&mut c, "mm").await.as_deref(),
        Some("varbinary(3072)")
    );
}

/// With a local alias of 768 dimensions in `ai.embedding_models`
/// (`local:e5`): declaring with it, or with any alias while the value has
/// it, is refused (39997), naming the alias and the 384 dimensions.
#[ignore = "live: see this file's docs"]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_local_alias_of_other_dimensions_is_refused() {
    let gw = gateways();
    let mut c = conn(&gw[&leader().await].0, Some(DB)).await;
    let t = Instant::now();
    let (code, msg) = loop {
        match c
            .query_drop(
                "CREATE TABLE e5 (id INT PRIMARY KEY, body TEXT, \
                 emb VECTOR(768) GENERATED BY EMBEDDING(body) USING MODEL 'local:e5')",
            )
            .await
        {
            Err(mysql_async::Error::Server(e)) if e.code == 39997 && e.message.contains("384") => {
                break (e.code, e.message);
            }
            Ok(()) => panic!("local:e5 (768 dimensions) was accepted"),
            r => {
                assert!(
                    t.elapsed() < Duration::from_secs(60),
                    "the setting didn't reach the gateway: {r:?}"
                );
                tokio::time::sleep(Duration::from_secs(1)).await;
            }
        }
    };
    println!("{code}: {msg}");
    assert!(msg.contains("local:e5") && msg.contains("768"), "{msg}");
    let (code, msg) = fails(
        &mut c,
        &format!(
            "CREATE TABLE e5b (id INT PRIMARY KEY, body TEXT, \
             emb VECTOR(384) GENERATED BY EMBEDDING(body) USING MODEL '{MODEL}')"
        ),
    )
    .await;
    assert_eq!(code, 39997, "{msg}");
    assert!(msg.contains("local:e5"), "{msg}");
    let (code, msg) = fails(
        &mut c,
        "CREATE RETRIEVAL INDEX rx_e5 ON doc (body) EMBED WITH MODEL 'local:e5'",
    )
    .await;
    println!("retrieval: {code}: {msg}");
    assert_eq!(code, 39997, "{msg}");
}

/// A `VECTOR INDEX` added while a new generation fills is still there after
/// its cutover, and one dropped meanwhile stays dropped.
#[ignore = "live: see this file's docs"]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn index_changes_during_a_new_generation_are_kept() {
    let gw = gateways();
    let mut c = conn(&gw[&leader().await].0, Some(DB)).await;
    must(&mut c, "DROP TABLE IF EXISTS ix").await;
    must(
        &mut c,
        &format!(
            "CREATE TABLE ix (id INT PRIMARY KEY, body TEXT, \
             emb VECTOR(384) GENERATED BY EMBEDDING(body) USING MODEL '{MODEL}')"
        ),
    )
    .await;
    insert_rows(&mut c, "ix", 1..=40).await;
    assert_eq!(settle(&mut c, "ix", "body", 300).await, 0, "ix not filled");
    let keys = |sc: &str| sc.matches("VECTOR KEY").count();
    for (g, source, change, want) in [
        (
            2,
            "CONCAT('a ', body)",
            "ALTER TABLE ix ADD VECTOR INDEX v (emb) DISTANCE=cosine",
            1,
        ),
        (3, "CONCAT('b ', body)", "ALTER TABLE ix DROP INDEX v", 0),
    ] {
        // Slow, so the change lands while the generation fills.
        must(
            &mut c,
            "ALTER TENANT SPRIG SET (ai.embedding.rows_per_s = 4)",
        )
        .await;
        tokio::time::sleep(Duration::from_millis(1500)).await;
        must(
            &mut c,
            &format!(
                "ALTER TABLE ix MODIFY COLUMN emb VECTOR(384) GENERATED BY EMBEDDING({source}) \
                 USING MODEL '{MODEL}'"
            ),
        )
        .await;
        tokio::time::sleep(Duration::from_secs(3)).await;
        must(&mut c, change).await;
        must(&mut c, "ALTER TENANT SPRIG RESET (ai.embedding.rows_per_s)").await;
        cut_over(&mut c, "ix", g, 300).await;
        let sc: (String, String) = c
            .query_first("SHOW CREATE TABLE ix")
            .await
            .unwrap()
            .unwrap();
        println!("generation {g} cut over after `{change}`");
        assert_eq!(keys(&sc.1), want, "{}", sc.1);
        assert!(!sc.1.contains("_sprig_"), "{}", sc.1);
    }
    must(&mut c, "DROP TABLE ix").await;
}

/// On this build: the runner switched `doc.emb` to `VECTOR(384)` in place
/// with the same bytes; it takes a `VECTOR INDEX`, `VEC_DISTANCE` resolves
/// and the graph answers `ORDER BY ... LIMIT` (`EXPLAIN`, recall against
/// the exact order); a new generation keeps the column's type and its
/// index; a new declaration is `VECTOR(n)` from the start.
#[ignore = "live: see this file's docs"]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_column_is_switched_in_place_and_indexed() {
    let gw = gateways();
    let l = leader().await;
    println!("leader: gw{l}");
    let mut c = conn(&gw[&l].0, Some(DB)).await;
    must(&mut c, "ALTER TENANT SPRIG RESET (ai.embedding.rows_per_s)").await;
    // The switch, by the runner, soon after the gateway starts.
    let t0 = Instant::now();
    loop {
        if column_type(&mut c, "doc").await.as_deref() == Some("vector(384)") {
            break;
        }
        assert!(
            t0.elapsed() < Duration::from_secs(180),
            "doc.emb not switched: {:?}",
            column_type(&mut c, "doc").await
        );
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
    println!(
        "switched {:.1} s after the test started",
        t0.elapsed().as_secs_f64()
    );
    // The same bytes (rows 7 to 56's bad bytes embedded again: the same
    // vectors).
    let t1 = Instant::now();
    loop {
        let differ = count(
            &mut c,
            "SELECT COUNT(*) FROM doc d JOIN snap s ON s.id = d.id \
             WHERE d.emb IS NULL OR MD5(d.emb) <> s.m",
        )
        .await;
        if differ == 0 {
            break;
        }
        assert!(
            t1.elapsed() < Duration::from_secs(120),
            "{differ} rows' vectors changed in the switch"
        );
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
    // One type everywhere; the hidden columns stay hidden.
    let sc: (String, String) = c
        .query_first("SHOW CREATE TABLE doc")
        .await
        .unwrap()
        .unwrap();
    assert!(
        sc.1.contains("`emb` vector(384) GENERATED BY EMBEDDING(") && !sc.1.contains("_sprig_"),
        "{}",
        sc.1
    );
    let described: Vec<(String, String)> = c
        .query_map("DESCRIBE doc", |r: Row| {
            (
                r.get::<String, _>(0).unwrap(),
                r.get::<String, _>(1).unwrap(),
            )
        })
        .await
        .unwrap();
    assert_eq!(
        described,
        vec![
            ("id".to_owned(), "int(11)".to_owned()),
            ("body".to_owned(), "text".to_owned()),
            ("emb".to_owned(), "vector(384)".to_owned())
        ]
    );
    assert_eq!(
        count(
            &mut c,
            &format!(
                "SELECT COUNT(*) FROM information_schema.COLUMNS WHERE TABLE_SCHEMA = '{DB}' \
                 AND TABLE_NAME = 'doc' AND COLUMN_NAME LIKE '\\_sprig%'"
            )
        )
        .await,
        0
    );
    let s: Vec<_> = show(&mut c)
        .await
        .into_iter()
        .filter(|r| r.0 == "doc")
        .collect();
    assert!(
        s.len() == 1 && s[0].2 == 1 && s[0].3 && s[0].4 == "ready",
        "{s:?}"
    );
    // The index, VEC_DISTANCE and the graph.
    must(
        &mut c,
        "ALTER TABLE doc ADD VECTOR INDEX v (emb) DISTANCE=cosine",
    )
    .await;
    let idx: Vec<(String, String)> = c
        .query_map("SHOW INDEX FROM doc", |r: Row| {
            (
                r.get::<String, _>(2).unwrap(),
                r.get::<String, _>(10).unwrap(),
            )
        })
        .await
        .unwrap();
    assert!(
        idx.contains(&("v".to_owned(), "VECTOR".to_owned())),
        "{idx:?}"
    );
    let q1 = vector_lit(&mut c, "doc", 1).await;
    let d = text(
        &mut c,
        &format!("SELECT CAST(VEC_DISTANCE(emb, {q1}) AS CHAR) FROM doc WHERE id = 1"),
    )
    .await
    .unwrap();
    assert!(d.parse::<f64>().unwrap().abs() < 1e-6, "{d}");
    let waited = graph_ready(&mut c, "doc", "v", &q1, 60).await;
    let (r, tg, te) = recall(&mut c, "doc", &QUERIES).await;
    println!(
        "switched column: graph after {waited:.1} s; recall@10 {r:.3}, graph {tg:.1} ms, exact {te:.1} ms"
    );
    assert!(r >= 0.9, "recall@10 {r}");
    // `MODIFY c VECTOR(n)` on an embedded column: the switch (already
    // made: nothing changes); other dimensions or other attributes: no.
    must(&mut c, "ALTER TABLE doc MODIFY emb VECTOR(384)").await;
    assert_eq!(
        fails(&mut c, "ALTER TABLE doc MODIFY emb VECTOR(100)")
            .await
            .0,
        39997
    );
    assert_eq!(
        fails(&mut c, "ALTER TABLE doc MODIFY emb VECTOR(384) NOT NULL")
            .await
            .0,
        39997
    );
    assert_eq!(explain(&mut c, "doc", &q1).await.1, "v");
    // New rows are filled and found through the graph.
    insert_rows(&mut c, "doc", ROWS + 1..=ROWS + 20).await;
    assert_eq!(
        settle(&mut c, "doc", "body", 180).await,
        0,
        "new rows not filled"
    );
    let q = vector_lit(&mut c, "doc", ROWS + 5).await;
    let first = ids(
        &mut c,
        &format!(
            "SELECT id FROM doc WHERE emb IS NOT NULL ORDER BY VEC_DISTANCE(emb, {q}) LIMIT 1"
        ),
    )
    .await;
    assert_eq!(first, vec![ROWS + 5]);
    // A new generation: VECTOR(384) after its cutover, with its index.
    must(
        &mut c,
        &format!(
            "ALTER TABLE doc MODIFY emb VECTOR(384) GENERATED BY EMBEDDING(UPPER(body)) USING MODEL '{MODEL}'"
        ),
    )
    .await;
    let t2 = Instant::now();
    cut_over(&mut c, "doc", 2, 900).await;
    println!(
        "generation 2 cut over in {:.1} s",
        t2.elapsed().as_secs_f64()
    );
    assert_eq!(wrong(&mut c, "doc", "UPPER(body)").await, 0);
    assert_eq!(
        column_type(&mut c, "doc").await.as_deref(),
        Some("vector(384)")
    );
    let sc: (String, String) = c
        .query_first("SHOW CREATE TABLE doc")
        .await
        .unwrap()
        .unwrap();
    assert!(
        sc.1.contains("VECTOR KEY `v` (`emb`)") && !sc.1.contains("_sprig_"),
        "{}",
        sc.1
    );
    let q1 = vector_lit(&mut c, "doc", 1).await;
    let waited = graph_ready(&mut c, "doc", "v", &q1, 120).await;
    let (r, tg, te) = recall(&mut c, "doc", &QUERIES).await;
    println!(
        "generation 2: graph after {waited:.1} s; recall@10 {r:.3}, graph {tg:.1} ms, exact {te:.1} ms"
    );
    assert!(r >= 0.9, "recall@10 {r}");
    // A new declaration: VECTOR(384) at once, with an index in its CREATE.
    must(
        &mut c,
        &format!(
            "CREATE TABLE doc2 (id INT PRIMARY KEY, body TEXT, \
             emb VECTOR(384) GENERATED BY EMBEDDING(body) USING MODEL '{MODEL}', \
             VECTOR INDEX v2 (emb))"
        ),
    )
    .await;
    assert_eq!(
        column_type(&mut c, "doc2").await.as_deref(),
        Some("vector(384)")
    );
    insert_rows(&mut c, "doc2", 1..=60).await;
    assert_eq!(
        settle(&mut c, "doc2", "body", 180).await,
        0,
        "doc2 not filled"
    );
    let q = vector_lit(&mut c, "doc2", 30).await;
    graph_ready(&mut c, "doc2", "v2", &q, 60).await;
    let first = ids(
        &mut c,
        &format!(
            "SELECT id FROM doc2 WHERE emb IS NOT NULL ORDER BY VEC_DISTANCE(emb, {q}) LIMIT 1"
        ),
    )
    .await;
    assert_eq!(first, vec![30]);
    // Any other nullable VECTOR column keeps MariaDB's rule.
    assert_eq!(
        fails(
            &mut c,
            "CREATE TABLE plain (id INT PRIMARY KEY, w VECTOR(3), VECTOR INDEX (w))"
        )
        .await
        .0,
        1252
    );
}

/// The change feed of a table, from now on (SSE), read on a task of its
/// own.
struct Feed {
    got: std::sync::Arc<std::sync::Mutex<Vec<u8>>>,
    task: tokio::task::JoinHandle<()>,
}

impl Feed {
    async fn open(http: &str, db: &str, table: &str) -> Self {
        use base64::Engine as _;
        let auth = base64::engine::general_purpose::STANDARD.encode(format!(
            "{}:{}",
            var("SPRIG_LIVE_USER"),
            var("SPRIG_LIVE_PASSWORD")
        ));
        let mut s = tokio::net::TcpStream::connect(http).await.unwrap();
        s.write_all(
            format!(
                "GET /v1/databases/{db}/changes?objects={table} HTTP/1.1\r\nhost: {http}\r\nauthorization: Basic {auth}\r\naccept: text/event-stream\r\n\r\n"
            )
            .as_bytes(),
        )
        .await
        .unwrap();
        let got = std::sync::Arc::new(std::sync::Mutex::new(Vec::<u8>::new()));
        let task = tokio::spawn({
            let got = std::sync::Arc::clone(&got);
            async move {
                let mut chunk = vec![0u8; 65536];
                while let Ok(n) = s.read(&mut chunk).await {
                    if n == 0 {
                        return;
                    }
                    got.lock().unwrap().extend_from_slice(&chunk[..n]);
                }
            }
        });
        tokio::time::sleep(Duration::from_secs(2)).await;
        Self { got, task }
    }

    /// The row change events it got, and its text.
    fn stop(self) -> (Vec<Value>, String) {
        self.task.abort();
        let text = String::from_utf8_lossy(&self.got.lock().unwrap()).into_owned();
        assert!(
            text.starts_with("HTTP/1.1 200"),
            "{}",
            text.chars().take(300).collect::<String>()
        );
        let events = text
            .split("\n\n")
            .filter_map(|b| {
                b.lines()
                    .find_map(|l| l.strip_prefix("data: "))
                    .and_then(|d| serde_json::from_str::<Value>(d.trim()).ok())
            })
            .filter(|e| {
                matches!(
                    e["op"].as_str(),
                    Some("c" | "u" | "d" | "insert" | "update" | "delete")
                )
            })
            .collect();
        (events, text)
    }
}

/// The statement the runner switches a column with, on a plain table: its
/// rows are checked and kept, and the change feed gets no row event for it,
/// one `ddl` event, and goes on. And a new embedded column's fill sends none,
/// its hidden columns in no image.
#[ignore = "live: see this file's docs"]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_type_change_into_vector_sends_no_row_events() {
    let gw = gateways();
    let l = leader().await;
    let db = "aivs_feed";
    let mut c = conn(&gw[&l].0, None).await;
    must(&mut c, &format!("DROP DATABASE IF EXISTS {db}")).await;
    must(&mut c, &format!("CREATE DATABASE {db}")).await;
    must(&mut c, &format!("USE {db}")).await;
    must(
        &mut c,
        "CREATE TABLE vt (id INT PRIMARY KEY, v VARBINARY(12))",
    )
    .await;
    let vals: Vec<String> = (1..=200)
        .map(|i| format!("({i}, VEC_FROMTEXT('[{i}, 1, 2]'))"))
        .collect();
    must(
        &mut c,
        &format!("INSERT INTO vt VALUES {}", vals.join(", ")),
    )
    .await;
    let feed = Feed::open(&gw[&l].1, db, "vt").await;
    must(&mut c, "ALTER TABLE vt MODIFY v VECTOR(3)").await;
    tokio::time::sleep(Duration::from_secs(3)).await;
    // The feed goes on after the definition change: a row written after it
    // is the one row event.
    must(
        &mut c,
        "INSERT INTO vt VALUES (201, VEC_FROMTEXT('[201, 1, 2]'))",
    )
    .await;
    tokio::time::sleep(Duration::from_secs(3)).await;
    let (events, feed_text) = feed.stop();
    let ddl = feed_text
        .split("\n\n")
        .filter_map(|b| {
            b.lines()
                .find_map(|l| l.strip_prefix("data: "))
                .and_then(|d| serde_json::from_str::<Value>(d.trim()).ok())
        })
        .filter(|e| e["op"].as_str() == Some("ddl"))
        .count();
    println!(
        "MODIFY into VECTOR(3), 200 rows: {} row events; feed: {}",
        events.len(),
        feed_text
            .chars()
            .rev()
            .take(400)
            .collect::<String>()
            .chars()
            .rev()
            .collect::<String>()
    );
    assert_eq!(ddl, 1, "the MODIFY's ddl event: {feed_text}");
    assert_eq!(events.len(), 1, "{events:?}");
    assert!(
        events[0].to_string().contains("201"),
        "the row written after the MODIFY: {events:?}"
    );
    assert_eq!(
        text(&mut c, "SELECT VEC_TOTEXT(v) FROM vt WHERE id = 7")
            .await
            .as_deref(),
        Some("[7,1,2]")
    );
    // An embedded column's fill on the VECTOR type: no events.
    must(
        &mut c,
        &format!(
            "CREATE TABLE doc (id INT PRIMARY KEY, body TEXT, \
             emb VECTOR(384) GENERATED BY EMBEDDING(body) USING MODEL '{MODEL}')"
        ),
    )
    .await;
    let feed = Feed::open(&gw[&l].1, db, "doc").await;
    insert_rows(&mut c, "doc", 1..=30).await;
    assert_eq!(settle(&mut c, "doc", "body", 180).await, 0, "not filled");
    tokio::time::sleep(Duration::from_secs(3)).await;
    let (events, _) = feed.stop();
    let ops: Vec<&str> = events.iter().filter_map(|e| e["op"].as_str()).collect();
    assert!(
        ops.len() == 30 && ops.iter().all(|o| matches!(*o, "c" | "insert")),
        "{ops:?}"
    );
    assert!(
        events
            .iter()
            .all(|e| !e.to_string().contains("_sprig_emb_")),
        "{events:?}"
    );
    must(&mut c, &format!("DROP DATABASE {db}")).await;
}

/// A retrieval index made on this build: its chunk table's `embedding` is
/// `VECTOR(384)`, and `RETRIEVE`'s vector list comes from the graph the
/// node makes on it at the first search.
#[ignore = "live: see this file's docs"]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn retrieve_reads_the_chunk_tables_graph() {
    let gw = gateways();
    let l = leader().await;
    let mut c = conn(&gw[&l].0, Some(DB)).await;
    must(&mut c, "DROP RETRIEVAL INDEX IF EXISTS rx").await;
    must(&mut c, "CREATE RETRIEVAL INDEX rx ON doc2 (body)").await;
    let t0 = Instant::now();
    loop {
        let rows: Vec<Row> = c
            .query(format!("SHOW RETRIEVAL INDEXES FROM {DB}"))
            .await
            .unwrap();
        let ready = rows.iter().any(|r| {
            let s = |i: usize| -> String {
                r.get_opt::<Option<String>, _>(i)
                    .and_then(Result::ok)
                    .flatten()
                    .unwrap_or_default()
            };
            s(0) == "rx" && s(4) == "ready" && s(5) == "60"
        });
        if ready {
            break;
        }
        assert!(t0.elapsed() < Duration::from_secs(300), "rx not ready");
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
    println!("rx ready in {:.1} s", t0.elapsed().as_secs_f64());
    // The first search may answer while the graph builds (39827); then
    // every hit has its vector rank and no warning.
    let t1 = Instant::now();
    let q = format!(
        "SELECT id, vector_rank FROM RETRIEVE(rx, '{}', 5)",
        body(30)
    );
    loop {
        let hits: Vec<(i32, Option<i64>)> = c.query(&q).await.unwrap();
        let warnings: Vec<Row> = c.query("SHOW WARNINGS").await.unwrap();
        if warnings.is_empty() && !hits.is_empty() && hits.iter().all(|h| h.1.is_some()) {
            assert_eq!(hits[0].0, 30, "{hits:?}");
            break;
        }
        assert!(
            t1.elapsed() < Duration::from_secs(60),
            "no vector list after 60 s: {hits:?}, {} warnings",
            warnings.len()
        );
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
    println!(
        "RETRIEVE on the graph after {:.1} s",
        t1.elapsed().as_secs_f64()
    );
    // New rows reach the chunk table (a VECTOR(384) column) and the graph.
    insert_rows(&mut c, "doc2", 61..=70).await;
    let q = format!("SELECT id FROM RETRIEVE(rx, '{}', 3)", body(65));
    let t2 = Instant::now();
    loop {
        let hits: Vec<i32> = c.query(&q).await.unwrap();
        if hits.first() == Some(&65) {
            break;
        }
        assert!(
            t2.elapsed() < Duration::from_secs(120),
            "row 65 not found: {hits:?}"
        );
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
}

/// On three gateways: the leader is killed; rows written through another
/// node are filled by the next leader, whose graph answers; a new
/// generation cut over there keeps the index.
#[ignore = "live, three gateways: see this file's docs"]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_graph_follows_a_leader_change() {
    let gw = gateways();
    assert!(gw.len() >= 3, "needs three gateways");
    let t: u64 = var("SPRIG_LIVE_TENANT_ID").parse().unwrap();
    let all: Vec<u64> = gw.keys().copied().collect();
    let a = leader().await;
    stack("kill", a);
    let rest: Vec<u64> = all.iter().copied().filter(|n| *n != a).collect();
    let t0 = Instant::now();
    let b = loop {
        if let Some(b) = current_leader(&gw, t, &rest).await {
            break b;
        }
        assert!(
            t0.elapsed() < Duration::from_secs(30),
            "no new leader in 30 s"
        );
        tokio::time::sleep(Duration::from_millis(500)).await;
    };
    let reader = *rest.iter().find(|n| **n != b).unwrap();
    println!(
        "gw{a} killed; gw{b} leads after {:.1} s; writing through gw{reader}",
        t0.elapsed().as_secs_f64()
    );
    let mut w = conn(&gw[&reader].0, Some(DB)).await;
    insert_rows(&mut w, "doc", 2001..=2020).await;
    assert_eq!(
        settle(&mut w, "doc", "UPPER(body)", 300).await,
        0,
        "rows after the kill not filled by gw{b}"
    );
    println!(
        "filled by gw{b} {:.1} s after the kill",
        t0.elapsed().as_secs_f64()
    );
    let mut c = conn(&gw[&b].0, Some(DB)).await;
    let q = vector_lit(&mut c, "doc", 2005).await;
    let waited = graph_ready(&mut c, "doc", "v", &q, 180).await;
    let first = ids(
        &mut c,
        &format!(
            "SELECT id FROM doc WHERE emb IS NOT NULL ORDER BY VEC_DISTANCE(emb, {q}) LIMIT 1"
        ),
    )
    .await;
    assert_eq!(first, vec![2005]);
    let (r, tg, te) = recall(&mut c, "doc", &QUERIES).await;
    println!(
        "new leader gw{b}: graph after {waited:.1} s; recall@10 {r:.3}, graph {tg:.1} ms, exact {te:.1} ms"
    );
    assert!(r >= 0.9, "recall@10 {r}");
    // The same answers through the node that doesn't lead (a session the
    // leader change moved is told to reconnect: 39502).
    drop(w);
    let sql =
        format!("SELECT id FROM doc WHERE emb IS NOT NULL ORDER BY VEC_DISTANCE(emb, {q}) LIMIT 1");
    let until = Instant::now() + Duration::from_secs(60);
    loop {
        let mut w = conn(&gw[&reader].0, Some(DB)).await;
        match w.query::<i32, _>(&sql).await {
            Ok(v) => {
                assert_eq!(v, vec![2005]);
                break;
            }
            Err(e) => {
                assert!(Instant::now() < until, "gw{reader}: {e}");
                println!("gw{reader}: {e}; again");
                tokio::time::sleep(Duration::from_secs(1)).await;
            }
        }
    }
    // A new generation on the new leader: its cutover keeps the index.
    must(
        &mut c,
        &format!(
            "ALTER TABLE doc MODIFY emb VECTOR(384) GENERATED BY EMBEDDING(body) USING MODEL '{MODEL}'"
        ),
    )
    .await;
    cut_over(&mut c, "doc", 3, 900).await;
    assert_eq!(wrong(&mut c, "doc", "body").await, 0);
    assert_eq!(
        column_type(&mut c, "doc").await.as_deref(),
        Some("vector(384)")
    );
    let q1 = vector_lit(&mut c, "doc", 1).await;
    graph_ready(&mut c, "doc", "v", &q1, 120).await;
    let (r, _, _) = recall(&mut c, "doc", &QUERIES).await;
    println!("generation 3 on gw{b}: recall@10 {r:.3}");
    assert!(r >= 0.9, "recall@10 {r}");
    stack("start", a);
    // The restarted node reads the same column.
    let until = Instant::now() + Duration::from_secs(120);
    loop {
        if let Ok(mut x) = Conn::new(opts(&gw[&a].0, Some(DB))).await
            && let Ok(v) = x
                .query::<i32, _>(format!(
                    "SELECT id FROM doc WHERE emb IS NOT NULL ORDER BY VEC_DISTANCE(emb, {q}) LIMIT 1"
                ))
                .await
            && v == vec![2005]
        {
            break;
        }
        assert!(
            Instant::now() < until,
            "gw{a} doesn't answer after its restart"
        );
        tokio::time::sleep(Duration::from_secs(1)).await;
    }
}

#[ignore = "live: see this file's docs"]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn drop_the_test_databases() {
    let gw = gateways();
    let mut c = conn(&gw[&leader().await].0, None).await;
    must(&mut c, &format!("DROP DATABASE IF EXISTS {DB}")).await;
    must(&mut c, "DROP DATABASE IF EXISTS aivs_feed").await;
}
