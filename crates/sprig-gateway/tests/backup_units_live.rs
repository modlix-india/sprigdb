//! A tenant with units beyond its own (N2P-13, N2P §1 item 3), on an
//! engine-only stack (`tools/live/stack.sh`, 1 or 3 gateways):
//!
//! - A table split into three shard units (rows written after the
//!   cutover) and a 3-partition stream with records (on three gateways
//!   its partitions commit through the tenant's partition groups): a
//!   backup either restores into a new tenant with every row and record,
//!   or is refused with 39560 (`ER_SPRIG_BACKUP_UNITS_NOT_COVERED`), and
//!   so is a restore of the tenant. The archive doesn't stall on the
//!   shard units or partition groups.
//! - A split never takes a MongoDB collection, a native graph's objects or
//!   a stream (39471), and `largest` picks only SQL tables.
//!
//! ```sh
//! SPRIG_LIVE_BACKUP_DIR=$PWD/target/live-backups tools/live/stack.sh up 3
//! tools/live/stack.sh tenant live
//! eval "$(tools/live/stack.sh env live | grep -v -- --endpoint | sed 's/^/export /')"
//! export SPRIG_LIVE_PORT SPRIG_LIVE_BIN SPRIG_LIVE_GATEWAYS=3
//! cargo test -p sprig-gateway --test backup_units_live -- --ignored --nocapture --test-threads 1
//! ```
//!
//! Each test works in a database of its own (`nbu_db`, `nsq_db`), dropped
//! at its start and kept at its end for inspection.

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::too_many_lines,
    clippy::print_stdout,
    clippy::cast_possible_truncation,
    clippy::many_single_char_names,
    missing_docs
)]

use std::collections::{BTreeMap, BTreeSet};
use std::time::{Duration, Instant};

use base64::Engine as _;
use bytes::Bytes;
use http_body_util::{BodyExt, Full};
use hyper_util::client::legacy::Client;
use hyper_util::client::legacy::connect::HttpConnector;
use hyper_util::rt::TokioExecutor;
use serde_json::{Value, json};

const IGNORE: &str = "live: needs `stack.sh up 1|3` with SPRIG_LIVE_BACKUP_DIR, and \
     SPRIG_LIVE_PORT, SPRIG_LIVE_TENANT, SPRIG_LIVE_USER, SPRIG_LIVE_PASSWORD, \
     SPRIG_LIVE_ADMIN, SPRIG_LIVE_BIN; tools/live/README.md";

fn var(name: &str) -> String {
    std::env::var(name)
        .ok()
        .filter(|s| !s.is_empty())
        .unwrap_or_else(|| panic!("live test run without {name} ({IGNORE})"))
}

fn base() -> u64 {
    var("SPRIG_LIVE_PORT").parse().unwrap()
}

fn gateways() -> u64 {
    std::env::var("SPRIG_LIVE_GATEWAYS")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(1)
}

type Http = Client<HttpConnector, Full<Bytes>>;

fn http() -> Http {
    Client::builder(TokioExecutor::new()).build_http()
}

async fn call(
    h: &Http,
    method: &str,
    url: &str,
    auth: Option<(&str, &str)>,
    body: &Value,
) -> (u16, Value) {
    let mut b = hyper::Request::builder()
        .method(method)
        .uri(url)
        .header("content-type", "application/json");
    if let Some((u, p)) = auth {
        b = b.header(
            "authorization",
            format!(
                "Basic {}",
                base64::engine::general_purpose::STANDARD.encode(format!("{u}:{p}"))
            ),
        );
    }
    let req = b
        .body(Full::new(Bytes::from(if body.is_null() {
            String::new()
        } else {
            body.to_string()
        })))
        .unwrap();
    match tokio::time::timeout(Duration::from_secs(600), h.request(req)).await {
        Ok(Ok(r)) => {
            let st = r.status().as_u16();
            let b = r.into_body().collect().await.unwrap().to_bytes();
            (
                st,
                serde_json::from_slice(&b)
                    .unwrap_or_else(|_| Value::String(String::from_utf8_lossy(&b).into_owned())),
            )
        }
        Ok(Err(e)) => (0, Value::String(e.to_string())),
        Err(_) => (0, Value::String("timed out".into())),
    }
}

fn http_of(n: u64) -> String {
    format!("http://127.0.0.1:{}", base() + 100 * n + 1)
}

/// An admin route on gateway `n` (the stack's admin needs no login).
async fn admin(h: &Http, n: u64, path: &str, body: &Value) -> (u16, Value) {
    call(h, "POST", &format!("{}{path}", http_of(n)), None, body).await
}

/// SQL through gateway `n`'s REST API as `user`, retried while the answer
/// is retryable (a leadership settling), up to two minutes.
async fn sql_as(h: &Http, n: u64, user: &str, db: &str, sql: &str) -> (u16, Value) {
    let p = var("SPRIG_LIVE_PASSWORD");
    let deadline = Instant::now() + Duration::from_secs(120);
    loop {
        let r = call(
            h,
            "POST",
            &format!("{}/v1/databases/{db}/sql:execute", http_of(n)),
            Some((user, &p)),
            &json!({"sql": sql, "max_rows": 100_000}),
        )
        .await;
        let retry = matches!(r.0, 0 | 429 | 503) || r.1.to_string().contains("39502");
        if !retry || Instant::now() > deadline {
            return r;
        }
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
}

async fn sql(h: &Http, n: u64, db: &str, q: &str) -> Value {
    let (st, v) = sql_as(h, n, &var("SPRIG_LIVE_USER"), db, q).await;
    assert_eq!(st, 200, "{q}: {v}");
    v
}

fn rows(v: &Value) -> Vec<Vec<Value>> {
    v["results"]
        .as_array()
        .and_then(|r| r.last())
        .and_then(|r| r["rows"].as_array())
        .map(|r| {
            r.iter()
                .map(|x| x.as_array().cloned().unwrap_or_default())
                .collect()
        })
        .unwrap_or_default()
}

fn num(v: &Value) -> u64 {
    v.as_u64()
        .or_else(|| v.as_str().and_then(|s| s.parse().ok()))
        .unwrap_or_else(|| panic!("not a number: {v}"))
}

fn text(v: &Value) -> String {
    v.as_str().map_or_else(|| v.to_string(), str::to_owned)
}

fn sprigctl(args: &[&str]) -> (bool, String) {
    let out = std::process::Command::new(format!("{}/sprigctl", var("SPRIG_LIVE_BIN")))
        .arg("--endpoint")
        .arg(var("SPRIG_LIVE_ADMIN"))
        .args(args)
        .output()
        .expect("sprigctl runs");
    (
        out.status.success(),
        format!(
            "{}{}",
            String::from_utf8_lossy(&out.stdout),
            String::from_utf8_lossy(&out.stderr)
        ),
    )
}

/// `sprigctl tenant restore <name> --to now --as <as_name>` against
/// gateway 1 (the backup routes are the gateways'; it forwards the restore
/// to the new tenant's leader).
fn restore(name: &str, as_name: &str) -> (bool, String) {
    let out = std::process::Command::new(format!("{}/sprigctl", var("SPRIG_LIVE_BIN")))
        .args(["--endpoint", &http_of(1), "tenant", "restore", name])
        .args(["--to", "now", "--as", as_name])
        .output()
        .expect("sprigctl runs");
    (
        out.status.success(),
        format!(
            "{}{}",
            String::from_utf8_lossy(&out.stdout),
            String::from_utf8_lossy(&out.stderr)
        ),
    )
}

fn tenant_id(name: &str) -> u64 {
    let (ok, show) = sprigctl(&["-o", "json", "tenant", "show", name]);
    assert!(ok, "{show}");
    let v: Value = serde_json::from_str(show.trim()).unwrap();
    v["tenant_id"]
        .as_u64()
        .or_else(|| v["id"].as_u64())
        .unwrap()
}

/// The gateway leading `unit`, as gateway 1 sees it.
async fn leader_of(h: &Http, unit: u64) -> u64 {
    let deadline = Instant::now() + Duration::from_secs(60);
    loop {
        let (st, v) = call(
            h,
            "GET",
            &format!("{}/admin/v1/engine/units", http_of(1)),
            None,
            &Value::Null,
        )
        .await;
        if st == 200
            && let Some(l) = v["units"]
                .as_array()
                .and_then(|a| a.iter().find(|u| u["unit"].as_u64() == Some(unit)))
                .and_then(|u| u["leader"].as_u64())
                .filter(|l| *l > 0)
        {
            return l;
        }
        if gateways() == 1 {
            return 1;
        }
        assert!(Instant::now() < deadline, "no leader for unit {unit}: {v}");
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
}

/// `tenant`'s shard-0 objects and sizes, from `shards:list` on `home`.
async fn objects(h: &Http, home: u64, tenant: u64) -> BTreeMap<u64, (u64, bool)> {
    let (st, v) = admin(
        h,
        home,
        "/admin/v1/engine/shards:list",
        &json!({"tenant": tenant}),
    )
    .await;
    assert_eq!(st, 200, "{v}");
    v["objects"]
        .as_array()
        .unwrap()
        .iter()
        .map(|o| {
            (
                o["object"].as_u64().unwrap(),
                (o["shard0_bytes"].as_u64().unwrap_or(0), !o["map"].is_null()),
            )
        })
        .collect()
}

async fn wait_retired(h: &Http, home: u64, tenant: u64, job: u64) {
    let t0 = Instant::now();
    loop {
        let (_, v) = admin(
            h,
            home,
            "/admin/v1/engine/shards:list",
            &json!({"tenant": tenant}),
        )
        .await;
        let mine: Vec<Value> = v["jobs"]
            .as_array()
            .cloned()
            .unwrap_or_default()
            .into_iter()
            .filter(|j| j["job"].as_u64() == Some(job))
            .collect();
        if !mine.is_empty() && mine.iter().all(|j| j["phase"] == "retired") {
            return;
        }
        assert!(
            t0.elapsed() < Duration::from_secs(600),
            "job {job} didn't cut over: {v}"
        );
        tokio::time::sleep(Duration::from_millis(300)).await;
    }
}

/// Inserts rows `from..to` of `nbu_db.t` through `n`, 500 a statement.
async fn insert_rows(h: &Http, n: u64, from: u64, to: u64) {
    let mut i = from;
    while i < to {
        let end = (i + 500).min(to);
        let vals: Vec<String> = (i..end)
            .map(|k| format!("({k}, 'v{k}', '{}')", "p".repeat(64 + (k % 64) as usize)))
            .collect();
        sql(
            h,
            n,
            "nbu_db",
            &format!("INSERT INTO t (id, v, pad) VALUES {}", vals.join(",")),
        )
        .await;
        i = end;
    }
}

/// What a tenant holds: the table's row count and checksum, and each
/// stream partition's records (offset, value).
#[derive(Debug, PartialEq, Eq)]
struct Held {
    rows: u64,
    sum: u64,
    stream: BTreeMap<u64, Vec<(u64, String)>>,
}

async fn held(h: &Http, n: u64, user: &str) -> Result<Held, String> {
    let (st, v) = sql_as(
        h,
        n,
        user,
        "nbu_db",
        "SELECT COUNT(*), COALESCE(SUM(CRC32(CONCAT(id, ':', v, ':', pad))), 0) FROM t",
    )
    .await;
    if st != 200 {
        return Err(format!("table: {st} {v}"));
    }
    let r = rows(&v);
    let (rows_n, sum) = (num(&r[0][0]), num(&r[0][1]));
    let (st, v) = sql_as(
        h,
        n,
        user,
        "nbu_db",
        "SELECT partition_no, offset_no, value FROM ev",
    )
    .await;
    if st != 200 {
        return Err(format!("stream: {st} {v}"));
    }
    let mut stream: BTreeMap<u64, Vec<(u64, String)>> = BTreeMap::new();
    for r in rows(&v) {
        stream
            .entry(num(&r[0]))
            .or_default()
            .push((num(&r[1]), text(&r[2])));
    }
    for p in stream.values_mut() {
        p.sort_unstable();
    }
    Ok(Held {
        rows: rows_n,
        sum,
        stream,
    })
}

fn code_of(v: &Value) -> String {
    v.to_string()
}

/// The archive's last pass on each gateway, and its stall gauge: no unit
/// fails (a shard unit or partition group read as a tenant of its own did).
async fn archive_failures(h: &Http) -> Vec<String> {
    let mut out = Vec::new();
    for n in 1..=gateways() {
        let (st, v) = admin(h, n, "/admin/v1/engine/backups:archive", &json!({})).await;
        println!("archive pass on gw{n}: {st} {v}");
        assert_eq!(st, 200, "{v}");
        if v["failed"].as_array().is_some_and(|f| !f.is_empty()) {
            out.push(format!("gw{n}: {v}"));
        }
    }
    out
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "live: needs `stack.sh up 1|3` with SPRIG_LIVE_BACKUP_DIR, and SPRIG_LIVE_PORT, SPRIG_LIVE_TENANT, SPRIG_LIVE_USER, SPRIG_LIVE_PASSWORD, SPRIG_LIVE_ADMIN, SPRIG_LIVE_BIN; tools/live/README.md"]
async fn a_tenant_with_shard_units_and_partition_groups_is_backed_up_whole_or_refused() {
    let h = http();
    let name = var("SPRIG_LIVE_TENANT");
    let tenant = tenant_id(&name);
    let home = leader_of(&h, tenant).await;
    println!(
        "tenant {name} ({tenant}), home gw{home}, {} gateway(s)",
        gateways()
    );
    sql(&h, home, "-", "DROP DATABASE IF EXISTS nbu_db").await;
    sql(&h, home, "-", "CREATE DATABASE nbu_db").await;
    let before = objects(&h, home, tenant).await;
    sql(
        &h,
        home,
        "nbu_db",
        "CREATE TABLE t (id BIGINT NOT NULL PRIMARY KEY, v VARCHAR(40) NOT NULL, \
         pad VARCHAR(200) NOT NULL, KEY v (v))",
    )
    .await;
    insert_rows(&h, home, 0, 3000).await;
    let after = objects(&h, home, tenant).await;
    let table: Vec<u64> = after
        .keys()
        .filter(|o| !before.contains_key(o))
        .copied()
        .collect();
    assert_eq!(
        table.len(),
        1,
        "the table's object: before {before:?}, after {after:?}"
    );
    let table = table[0];

    // Three shard units.
    let (st, v) = admin(
        &h,
        home,
        "/admin/v1/engine/shards:split",
        &json!({"tenant": tenant, "object": table, "ways": 3}),
    )
    .await;
    assert_eq!(st, 200, "split: {v}");
    let job = v["job"].as_u64().unwrap();
    wait_retired(&h, home, tenant, job).await;
    println!("table {table} split three ways (job {job})");
    // Rows after the cutover, and changes to rows from before it.
    insert_rows(&h, home, 3000, 4000).await;
    sql(
        &h,
        home,
        "nbu_db",
        "UPDATE t SET v = CONCAT('u', id) WHERE id % 7 = 0",
    )
    .await;
    // A 3-partition stream with records in every partition.
    sql(&h, home, "nbu_db", "CREATE STREAM ev PARTITIONS 3").await;
    for b in 0..3u64 {
        let vals: Vec<String> = (b * 100..(b + 1) * 100)
            .map(|i| format!("('k{i}', 'record {i}', {})", i % 3))
            .collect();
        sql(
            &h,
            home,
            "nbu_db",
            &format!(
                "INSERT INTO ev (key, value, partition_no) VALUES {}",
                vals.join(",")
            ),
        )
        .await;
    }
    let want = held(&h, home, &var("SPRIG_LIVE_USER")).await.unwrap();
    println!(
        "source: {} rows (sum {}), stream partitions {:?}",
        want.rows,
        want.sum,
        want.stream
            .iter()
            .map(|(p, r)| (*p, r.len()))
            .collect::<Vec<_>>()
    );
    assert_eq!(want.rows, 4000);
    assert_eq!(want.stream.values().map(Vec::len).sum::<usize>(), 300);

    let (_, units) = call(
        &h,
        "GET",
        &format!("{}/admin/v1/engine/units", http_of(home)),
        None,
        &Value::Null,
    )
    .await;
    let mine: Vec<u64> = units["units"]
        .as_array()
        .cloned()
        .unwrap_or_default()
        .iter()
        .filter_map(|u| u["unit"].as_u64())
        .filter(|u| {
            *u == tenant
                || sprig_engine::shards::shard_of_unit(sprig_engine::UnitId(*u))
                    .is_some_and(|(t, _)| t == tenant)
                || sprig_streams::seg::group_of_unit(*u).is_some_and(|(t, _)| t == tenant)
        })
        .collect();
    println!("the tenant's units on gw{home}: {mine:?}");
    assert!(
        mine.len() >= 4,
        "the tenant's own unit and three shard units at least: {mine:?}"
    );

    // The archive covers what it can without failing on the other units
    // (asserted at the end, after the backup's outcome is known).
    let mut archive = archive_failures(&h).await;

    // The backup.
    let (st, v) = admin(
        &h,
        home,
        "/admin/v1/engine/backups:take",
        &json!({"tenant": tenant}),
    )
    .await;
    println!("backup: {st} {v}");
    let as_name = format!("{name}-nbu{}", std::process::id());
    if st == 200 {
        // Taken: the restore must hold everything.
        let (ok, out) = restore(&name, &as_name);
        println!("restore as {as_name}: {out}");
        assert!(ok, "{out}");
        let user = format!("{as_name}.app");
        let into = tenant_id(&as_name);
        let n = leader_of(&h, into).await;
        let got = held(&h, n, &user).await;
        println!("restored: {got:?}");
        assert_eq!(
            got.as_ref().ok(),
            Some(&want),
            "the restore lacks data: {got:?}"
        );
    } else {
        // Refused, with 39560 and what to do.
        assert!(
            code_of(&v).contains("39560"),
            "refused, but not with 39560: {v}"
        );
        assert!(code_of(&v).contains("M17"), "the refusal names M17: {v}");
        // A restore of the tenant (from any older backup) is refused too.
        let (ok, out) = restore(&name, &as_name);
        println!("restore as {as_name}: {out}");
        assert!(
            !ok,
            "a restore of a tenant with shard units went through: {out}"
        );
        assert!(
            out.contains("39560") || out.contains("no backup"),
            "the restore is refused with 39560 (or finds no backup): {out}"
        );
        // A restore check likewise.
        let (st, v) = admin(
            &h,
            home,
            "/admin/v1/engine/backups:verify",
            &json!({"tenant": tenant}),
        )
        .await;
        println!("verify: {st} {v}");
        assert_ne!(
            st, 200,
            "a restore check of a tenant with shard units went through: {v}"
        );
        // The refusal is counted for the alert (the gauge is refreshed
        // every 30 s).
        let deadline = Instant::now() + Duration::from_secs(45);
        loop {
            let (_, m) = call(
                &h,
                "GET",
                &format!("http://127.0.0.1:{}/metrics", base() + 90 + home),
                None,
                &Value::Null,
            )
            .await;
            let m = text(&m);
            let line = m
                .lines()
                .find(|l| l.starts_with("sprig_backup_units_not_covered"))
                .unwrap_or_default()
                .to_owned();
            let n: f64 = line
                .rsplit(' ')
                .next()
                .and_then(|x| x.parse().ok())
                .unwrap_or(0.0);
            if n >= 1.0 {
                println!("gauge: {line}");
                break;
            }
            assert!(
                Instant::now() < deadline,
                "sprig_backup_units_not_covered doesn't count the tenant: {line:?}"
            );
            tokio::time::sleep(Duration::from_secs(2)).await;
        }
    }
    archive.extend(archive_failures(&h).await);
    assert!(
        archive.is_empty(),
        "archive passes failed units of tenant {tenant}: {archive:?}"
    );
}

/// The objects in `now` not seen yet (then seen).
fn news(now: &BTreeMap<u64, (u64, bool)>, seen: &mut BTreeSet<u64>) -> Vec<u64> {
    let n: Vec<u64> = now.keys().filter(|o| !seen.contains(o)).copied().collect();
    seen.extend(n.iter().copied());
    n
}

async fn split_code(h: &Http, home: u64, tenant: u64, object: &Value) -> (u16, Value) {
    admin(
        h,
        home,
        "/admin/v1/engine/shards:split",
        &json!({"tenant": tenant, "object": object, "ways": 2}),
    )
    .await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "live: needs `stack.sh up 1|3`, and SPRIG_LIVE_PORT, SPRIG_LIVE_TENANT, SPRIG_LIVE_USER, SPRIG_LIVE_PASSWORD, SPRIG_LIVE_ADMIN, SPRIG_LIVE_BIN; tools/live/README.md"]
async fn a_split_takes_only_sql_tables() {
    use mongodb::bson::{Document, doc};
    let h = http();
    let name = var("SPRIG_LIVE_TENANT");
    let tenant = tenant_id(&name);
    let home = leader_of(&h, tenant).await;
    sql(&h, home, "-", "DROP DATABASE IF EXISTS nsq_db").await;
    sql(&h, home, "-", "CREATE DATABASE nsq_db").await;
    let mut seen: BTreeSet<u64> = objects(&h, home, tenant).await.keys().copied().collect();

    // A MongoDB collection, larger than the table below.
    let uri = format!(
        "mongodb://{}:{}@127.0.0.1:{}/?authSource=admin&directConnection=true",
        var("SPRIG_LIVE_USER"),
        var("SPRIG_LIVE_PASSWORD"),
        base() + 100 * home + 4
    );
    let client = mongodb::Client::with_uri_str(&uri).await.unwrap();
    let coll = client.database("nsq_db").collection::<Document>("docs");
    let docs: Vec<Document> = (0..2000)
        .map(|i| doc! {"_id": i, "body": "d".repeat(1000), "n": i})
        .collect();
    coll.insert_many(docs).await.unwrap();
    let collection = news(&objects(&h, home, tenant).await, &mut seen);
    println!("the collection's objects: {collection:?}");

    // A native graph with nodes and relationships.
    sql(&h, home, "nsq_db", "CREATE GRAPH g").await;
    let p = var("SPRIG_LIVE_PASSWORD");
    let u = var("SPRIG_LIVE_USER");
    let (st, v) = call(
        &h,
        "POST",
        &format!("{}/v1/databases/nsq_db.g/sql:execute", http_of(home)),
        Some((&u, &p)),
        &json!({"language": "cypher",
                "sql": "UNWIND range(1, 300) AS i CREATE (:P {i: i, s: 'node'})-[:R {w: i}]->(:Q {i: i})"}),
    )
    .await;
    println!("cypher: {st} {v}");
    let graph = news(&objects(&h, home, tenant).await, &mut seen);
    println!("the graph's objects: {graph:?}");

    // A stream with records.
    sql(&h, home, "nsq_db", "CREATE STREAM ev PARTITIONS 3").await;
    let vals: Vec<String> = (0..300)
        .map(|i| format!("('k{i}', '{}')", "r".repeat(200)))
        .collect();
    sql(
        &h,
        home,
        "nsq_db",
        &format!("INSERT INTO ev (key, value) VALUES {}", vals.join(",")),
    )
    .await;
    let stream = news(&objects(&h, home, tenant).await, &mut seen);
    println!("the stream's objects: {stream:?}");

    // A small SQL table.
    sql(
        &h,
        home,
        "nsq_db",
        "CREATE TABLE s (id INT PRIMARY KEY, v VARCHAR(20))",
    )
    .await;
    sql(
        &h,
        home,
        "nsq_db",
        "INSERT INTO s VALUES (1, 'a'), (2, 'b'), (3, 'c')",
    )
    .await;
    let table = news(&objects(&h, home, tenant).await, &mut seen);
    println!("the table's objects: {table:?}");
    assert_eq!(table.len(), 1, "{table:?}");

    let mut accepted = Vec::new();
    for (model, ids) in [
        ("collection", &collection),
        ("graph", &graph),
        ("stream", &stream),
    ] {
        for o in ids {
            let (st, v) = split_code(&h, home, tenant, &json!(o)).await;
            println!("split {model} object {o}: {st} {v}");
            if st == 200 {
                // Undo it at once, so the next request finds no job.
                let (ast, a) = admin(
                    &h,
                    home,
                    "/admin/v1/engine/shards:abort",
                    &json!({"tenant": tenant, "shard": 0}),
                )
                .await;
                println!("abort: {ast} {a}");
                accepted.push((model, *o, v));
            } else {
                assert!(code_of(&v).contains("39471"), "{model} {o}: {v}");
            }
        }
    }
    // `largest` picks the table, though the collection is larger. Other
    // tables of the tenant (earlier tests') may be larger still: only a
    // non-table pick is wrong.
    let (st, v) = split_code(&h, home, tenant, &json!("largest")).await;
    println!("split largest: {st} {v}");
    if st == 200 {
        let picked = v["objects"][0].as_u64().unwrap();
        if collection.contains(&picked) || graph.contains(&picked) || stream.contains(&picked) {
            accepted.push(("largest", picked, v.clone()));
        }
        // Undo it: the test leaves no job running.
        let job = v["job"].as_u64().unwrap();
        let (st, a) = admin(
            &h,
            home,
            "/admin/v1/engine/shards:abort",
            &json!({"tenant": tenant, "shard": 0}),
        )
        .await;
        println!("abort job {job}: {st} {a}");
    }
    assert!(
        accepted.is_empty(),
        "splits of non-SQL objects were accepted: {accepted:?}"
    );
}
