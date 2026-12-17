//! A tenant with units beyond its own (N2P-13, N2P §1 item 3), on an
//! engine-only stack (`tools/live/stack.sh`, 1 or 3 gateways):
//!
//! - A table split into three shard units (rows written after the
//!   cutover) and a 3-partition stream with records (on three gateways
//!   its partitions commit through the tenant's partition groups): the
//!   backup holds every unit and restores into a new tenant with every row
//!   and record (SE1676; it was refused with 39560 before, SE1690), and a
//!   restore check goes through. The archive doesn't stall on the shard
//!   units or partition groups.
//! - A split takes a native graph's object (its data by graph slot, SE1651)
//!   but never a MongoDB collection by id or a stream (39471), and
//!   `largest` picks only SQL tables.
//! - A bank over a table split four ways, restored to moments mid-commit:
//!   every restore holds the same total (SE1940).
//! - N2 M17's live gate (SE1946): a bank split four ways while transfers
//!   run, two shards merged back, the tenant's leading gateway killed; its
//!   change stream holds every transfer whole and in order, and restores
//!   to 20 moments hold the same total.
//! - One cut for the newest state (SE2080): a backup taken while transfers
//!   run across a table split four ways, then a restore of the newest
//!   state while they still run: every shard is restored at the restore's
//!   cut (each account equals the change stream's state at that commit
//!   timestamp) and the total is exact.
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
    // Each phase is timed, also when the caller gives up on it: a slow
    // one is named (SE2333: a feed reader's admin call once went
    // unanswered for over 120 s, with no trace of which phase it was in).
    let what = format!("{method} {url}");
    let head = SlowPhase::new(&what, "the answer's head");
    match tokio::time::timeout(Duration::from_secs(600), h.request(req)).await {
        Ok(Ok(r)) => {
            drop(head);
            let st = r.status().as_u16();
            let body = SlowPhase::new(&what, "the answer's body");
            let b = match tokio::time::timeout(Duration::from_secs(600), r.into_body().collect())
                .await
            {
                Ok(Ok(b)) => b.to_bytes(),
                Ok(Err(e)) => return (0, Value::String(format!("body: {e}"))),
                Err(_) => return (0, Value::String("timed out in the body".into())),
            };
            drop(body);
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

/// Prints a phase of a [`call`] that took over 10 s when it ends (or is
/// given up).
struct SlowPhase<'a> {
    what: &'a str,
    phase: &'static str,
    t0: Instant,
}

impl<'a> SlowPhase<'a> {
    fn new(what: &'a str, phase: &'static str) -> Self {
        Self {
            what,
            phase,
            t0: Instant::now(),
        }
    }
}

impl Drop for SlowPhase<'_> {
    fn drop(&mut self) {
        if self.t0.elapsed() > Duration::from_secs(10) {
            println!(
                "call: {}: {} took {:?} (ended at {})",
                self.what,
                self.phase,
                self.t0.elapsed(),
                now_ms()
            );
        }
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
/// is retryable (a leadership settling; a deadlock or lock wait, 1213 and
/// 1205, rolled back; a moved leader, 39110; a busy shard, 39470; a shard
/// map changed by a split or merge cutover, 39424: refused before anything
/// was written, as SE1600 clients retry them), up to two minutes.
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
        let body = r.1.to_string();
        let retry = matches!(r.0, 0 | 429 | 503)
            || body.contains("39502")
            || ["1213", "1205", "39110", "39470", "39424"]
                .iter()
                .any(|c| body.contains(&format!("\"code\":{c}")));
        if !retry || Instant::now() > deadline {
            return r;
        }
        // The server's message for each retried error (a retry of a
        // statement that was partly done would hide behind it).
        println!(
            "retrying on gw{n} after {}: {}",
            r.0,
            body.chars().take(400).collect::<String>()
        );
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
}

async fn sql(h: &Http, n: u64, db: &str, q: &str) -> Value {
    let (st, v) = sql_as(h, n, &var("SPRIG_LIVE_USER"), db, q).await;
    assert_eq!(st, 200, "{q}: {v}");
    v
}

/// [`sql_as`] that must answer 200.
async fn sql_by(h: &Http, n: u64, user: &str, db: &str, q: &str) -> Value {
    let (st, v) = sql_as(h, n, user, db, q).await;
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
    // A record appended twice has its own offset and the same value
    // (SE2280's duplicated append).
    for (p, r) in &want.stream {
        let offs: std::collections::BTreeSet<u64> = r.iter().map(|x| x.0).collect();
        let vals: std::collections::BTreeSet<&String> = r.iter().map(|x| &x.1).collect();
        println!(
            "partition {p}: {} records, {} distinct offsets {:?}..{:?}, {} distinct values",
            r.len(),
            offs.len(),
            offs.first(),
            offs.last(),
            vals.len()
        );
    }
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
    // Every unit is backed up (SE1676): the restore holds everything.
    assert_eq!(st, 200, "the backup was refused: {v}");
    let units = v["manifest"]["units"].as_array().map_or(0, Vec::len);
    assert_eq!(units, mine.len(), "the backup's units vs the tenant's: {v}");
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
    // A restore check of the tenant goes through too.
    let (st, v) = admin(
        &h,
        home,
        "/admin/v1/engine/backups:verify",
        &json!({"tenant": tenant}),
    )
    .await;
    println!("verify: {st} {v}");
    assert_eq!(st, 200, "the restore check was refused: {v}");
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
async fn a_split_takes_sql_tables_and_graphs_only() {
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

    // A graph's data splits by graph slot (SE1651): its object id is
    // accepted, and the job is aborted at once (or, if it already cut
    // over, left to retire).
    assert!(!graph.is_empty(), "the graph made no object");
    for o in &graph {
        let (st, v) = split_code(&h, home, tenant, &json!(o)).await;
        println!("split graph object {o}: {st} {v}");
        assert_eq!(st, 200, "graph {o}: {v}");
        assert_eq!(
            v["sources"],
            json!([1]),
            "a graph splits out of shard 1: {v}"
        );
        let job = v["job"].as_u64().unwrap();
        let (ast, a) = admin(
            &h,
            home,
            "/admin/v1/engine/shards:abort",
            &json!({"tenant": tenant, "shard": 0}),
        )
        .await;
        println!("abort graph job {job}: {ast} {a}");
        if ast != 200 {
            wait_retired(&h, home, tenant, job).await;
        }
    }
    // Collections (through shardCollection) and streams still answer 39471.
    let mut accepted = Vec::new();
    for (model, ids) in [("collection", &collection), ("stream", &stream)] {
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
    // `largest` picks the table, though the collection is larger: never a
    // graph, collection or stream. Other tables of the tenant (earlier
    // tests') may be larger still: only a non-table pick is wrong.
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

fn now_ms() -> u64 {
    u64::try_from(
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_millis(),
    )
    .unwrap()
}

/// `stack.sh <cmd> <args>` (tenant, kill, start). `tenant <name>` makes the new tenant's
/// app login with this run's `SPRIG_LIVE_PASSWORD`: with stack.sh's own
/// default, a run whose logins have another password got 1045 at the new
/// tenant's first SQL.
fn stack(args: &[&str]) -> bool {
    let pw = var("SPRIG_LIVE_PASSWORD");
    let mut args = args.to_vec();
    if args.len() == 2 && args[0] == "tenant" {
        args.push(&pw);
    }
    std::process::Command::new(var("SPRIG_LIVE_STACK"))
        .args(&args)
        .status()
        .is_ok_and(|s| s.success())
}

/// Whether gateway `n` answers its admin route.
async fn answers(h: &Http, n: u64) -> bool {
    let (st, _) = call(
        h,
        "GET",
        &format!("{}/admin/v1/engine/units", http_of(n)),
        None,
        &Value::Null,
    )
    .await;
    st == 200
}

/// Restores `tenant` as of `to_ms` into a new tenant `as_name` (killing
/// gateway 1 `kill_ms` into it when set, then retrying), and returns the
/// new tenant's (sum of balances, accounts).
async fn restore_bank(
    h: &Http,
    tenant: u64,
    as_name: &str,
    to_ms: u64,
    kill_ms: Option<u64>,
) -> (i64, i64) {
    assert!(stack(&["tenant", as_name]), "stack.sh tenant {as_name}");
    let into = tenant_id(as_name);
    let body = json!({"tenant": tenant, "into": into, "to_ms": to_ms, "replace": true});
    let mut done = false;
    if let Some(ms) = kill_ms {
        let (h2, b) = (h.clone(), body.clone());
        let run =
            tokio::spawn(
                async move { admin(&h2, 1, "/admin/v1/engine/backups:restore", &b).await },
            );
        tokio::time::sleep(Duration::from_millis(ms)).await;
        assert!(stack(&["kill", "gw1"]), "kill gw1");
        let (st, out) = run.await.unwrap_or((0, Value::Null));
        assert!(stack(&["start", "gw1"]), "start gw1");
        let deadline = Instant::now() + Duration::from_secs(90);
        while !answers(h, 1).await {
            assert!(Instant::now() < deadline, "gw1 didn't come back");
            tokio::time::sleep(Duration::from_millis(500)).await;
        }
        println!(
            "restore into {as_name} killed at {ms} ms: {st} {}",
            out.to_string().chars().take(160).collect::<String>()
        );
        done = st == 200;
    }
    let deadline = Instant::now() + Duration::from_secs(180);
    while !done {
        let (st, v) = admin(h, 1, "/admin/v1/engine/backups:restore", &body).await;
        if st == 200 {
            println!(
                "restore into {as_name} at {to_ms}: {}",
                v.to_string().chars().take(700).collect::<String>()
            );
            done = true;
            continue;
        }
        assert!(
            Instant::now() < deadline
                && (st == 0 || v["retryable"] == true || v.to_string().contains("retry")),
            "restore into {as_name} at {to_ms}: {st} {v}"
        );
        tokio::time::sleep(Duration::from_secs(1)).await;
    }
    // Read over MySQL (what the restore holds); the REST route is asked
    // once too, and a stale answer there only reported (a separate check).
    let user = format!("{as_name}.app");
    let addr = format!("127.0.0.1:{}", base() + 106);
    let (host, port) = addr.rsplit_once(':').unwrap();
    let deadline = Instant::now() + Duration::from_secs(120);
    let got = loop {
        let o = mysql_async::OptsBuilder::default()
            .ip_or_hostname(host)
            .tcp_port(port.parse().unwrap())
            .user(Some(user.clone()))
            .pass(Some(var("SPRIG_LIVE_PASSWORD")))
            .ssl_opts(Some(
                mysql_async::SslOpts::default().with_danger_accept_invalid_certs(true),
            ))
            .prefer_socket(false);
        let r = async {
            let mut c = mysql_async::Conn::new(o).await?;
            mysql_async::prelude::Queryable::query_first::<(String, i64), _>(
                &mut c,
                "SELECT CAST(SUM(bal) AS CHAR), COUNT(*) FROM nbk_db.acct",
            )
            .await
        }
        .await;
        match r {
            Ok(Some((sum, n))) => break (sum.parse::<i64>().unwrap_or(-1), n),
            Ok(None) => break (-1, -1),
            Err(e) => {
                assert!(
                    Instant::now() < deadline,
                    "reading {as_name} over MySQL: {e}"
                );
                tokio::time::sleep(Duration::from_millis(500)).await;
            }
        }
    };
    let (st, v) = sql_as(h, 1, &user, "nbk_db", "SELECT COUNT(*) FROM acct").await;
    if st != 200 {
        println!("REST read of {as_name} right after its restore: {st} {v} (MySQL read it)");
    }
    got
}

/// A bank over a table split four ways, transfers across its shards (each a
/// commit across units), restored to moments in the middle of it into new
/// tenants: every restored bank holds the same total (no commit across
/// units comes back half), and a restore killed part way finishes on retry
/// (N2 M17 step 6, SE1940).
#[tokio::test(flavor = "multi_thread", worker_threads = 6)]
#[ignore = "live: needs `stack.sh up 1|3` with SPRIG_LIVE_BACKUP_DIR, and SPRIG_LIVE_PORT, SPRIG_LIVE_TENANT, SPRIG_LIVE_USER, SPRIG_LIVE_PASSWORD, SPRIG_LIVE_ADMIN, SPRIG_LIVE_BIN, SPRIG_LIVE_STACK; tools/live/README.md"]
async fn a_bank_across_shards_restores_whole_at_moments_mid_commit() {
    const ACCOUNTS: i64 = 64;
    let h = http();
    let name = var("SPRIG_LIVE_TENANT");
    let tenant = tenant_id(&name);
    let home = leader_of(&h, tenant).await;
    sql(&h, home, "-", "DROP DATABASE IF EXISTS nbk_db").await;
    sql(&h, home, "-", "CREATE DATABASE nbk_db").await;
    let before = objects(&h, home, tenant).await;
    sql(&h, home, "nbk_db", "CREATE TABLE acct (id BIGINT NOT NULL PRIMARY KEY, bal BIGINT NOT NULL, pad VARCHAR(200) NOT NULL)").await;
    let vals: Vec<String> = (0..ACCOUNTS)
        .map(|i| format!("({i}, 1000, '{}')", "p".repeat(150)))
        .collect();
    sql(
        &h,
        home,
        "nbk_db",
        &format!("INSERT INTO acct (id, bal, pad) VALUES {}", vals.join(",")),
    )
    .await;
    let table = *objects(&h, home, tenant)
        .await
        .keys()
        .find(|o| !before.contains_key(o))
        .expect("the table's object");
    let (st, v) = admin(
        &h,
        home,
        "/admin/v1/engine/shards:split",
        &json!({"tenant": tenant, "object": table, "ways": 4}),
    )
    .await;
    assert_eq!(st, 200, "split: {v}");
    wait_retired(&h, home, tenant, v["job"].as_u64().unwrap()).await;
    let (st, v) = admin(
        &h,
        home,
        "/admin/v1/engine/backups:take",
        &json!({"tenant": tenant}),
    )
    .await;
    assert_eq!(st, 200, "backup: {v}");
    // Transfers for 20 s from 4 writers; moments taken all along.
    let stop = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
    let mut writers = Vec::new();
    for w in 0..4u64 {
        let (h, stop) = (h.clone(), stop.clone());
        let user = var("SPRIG_LIVE_USER");
        writers.push(tokio::spawn(async move {
            let (mut ok, mut failed) = (0u64, 0u64);
            let mut x = w * 7919 + 1;
            while !stop.load(std::sync::atomic::Ordering::Relaxed) {
                x = x.wrapping_mul(6_364_136_223_846_793_005).wrapping_add(1_442_695_040_888_963_407);
                let a = (x >> 33) % 64;
                let b = (a + 1 + (x >> 40) % 63) % 64;
                let amt = 1 + (x >> 50) % 50;
                let q = format!("UPDATE acct SET bal = bal + CASE WHEN id = {a} THEN -{amt} ELSE {amt} END WHERE id IN ({a}, {b})");
                let (st, _) = sql_as(&h, 1 + w % gateways(), &user, "nbk_db", &q).await;
                if st == 200 { ok += 1 } else { failed += 1 }
            }
            (ok, failed)
        }));
    }
    let mut moments = Vec::new();
    let t0 = Instant::now();
    while t0.elapsed() < Duration::from_secs(20) {
        tokio::time::sleep(Duration::from_millis(400)).await;
        moments.push(now_ms());
    }
    stop.store(true, std::sync::atomic::Ordering::Relaxed);
    for w in writers {
        let (ok, failed) = w.await.unwrap();
        println!("writer: {ok} transfers, {failed} refused");
    }
    let v = sql(&h, home, "nbk_db", "SELECT SUM(bal), COUNT(*) FROM acct").await;
    println!("source after the bank: {:?}", rows(&v));
    assert!(
        archive_failures(&h).await.is_empty(),
        "archive passes failed"
    );
    // Ten moments across the bank, the last restore killed part way.
    let pid = std::process::id() % 10_000;
    let mut restored = Vec::new();
    for (i, m) in moments
        .iter()
        .step_by((moments.len() / 10).max(1))
        .take(10)
        .enumerate()
    {
        let kill = (i == 9).then_some(300);
        let as_name = format!("{name}bk{pid}x{i}");
        let (sum, n) = restore_bank(&h, tenant, &as_name, *m, kill).await;
        println!("moment {i} ({m}): sum {sum}, accounts {n}");
        assert_eq!(
            (sum, n),
            (ACCOUNTS * 1000, ACCOUNTS),
            "moment {i} ({m}): a commit across shards came back half"
        );
        restored.push(as_name);
    }
    // The restore finished just before gw1 was killed (the 9th) reads on
    // gw1 too after its restart (SE2150).
    readable_everywhere(
        &h,
        &restored,
        "nbk_db",
        "SELECT COUNT(*) FROM acct",
        ACCOUNTS.unsigned_abs(),
    )
    .await;
}

/// What [`bank_stream`] read: the events (not heartbeats) in order, and how
/// often it opened the stream.
#[derive(Default)]
struct Stream {
    events: Vec<Value>,
    opens: u64,
}

/// Reads `nbk_db.acct`'s change stream (Server-Sent Events) from now until
/// `stop` on the gateway leading `tenant` (`on_follower`: on another one,
/// which leads none of the tenant's units, when there are several),
/// resuming after the last token whenever the stream ends (a gateway
/// killed, a stalled feed: 39803). A follower's merged feed waited on idle
/// units it didn't lead until closed timestamps per unit (SE1950, SE2006).
async fn bank_stream(
    h: Http,
    tenant: u64,
    user: String,
    on_follower: bool,
    stop: std::sync::Arc<std::sync::atomic::AtomicBool>,
    out: std::sync::Arc<std::sync::Mutex<Stream>>,
) {
    let auth = format!(
        "Basic {}",
        base64::engine::general_purpose::STANDARD
            .encode(format!("{user}:{}", var("SPRIG_LIVE_PASSWORD")))
    );
    let mut last = String::new();
    while !stop.load(std::sync::atomic::Ordering::Relaxed) {
        // Bounded: an admin call to a gateway just restarted after the
        // kill once never answered, and this reader stalled for the rest
        // of the run (a9 run 6).
        let Ok(lead) = tokio::time::timeout(Duration::from_secs(15), leader_of(&h, tenant)).await
        else {
            println!("stream: the tenant's leader wasn't answered in 15 s; asking again");
            continue;
        };
        let n = if on_follower && gateways() > 1 {
            lead % gateways() + 1
        } else {
            lead
        };
        let q = if last.is_empty() {
            "?objects=acct".to_owned()
        } else {
            format!("?objects=acct&start_after={last}")
        };
        let req = hyper::Request::get(format!("{}/v1/databases/nbk_db/changes{q}", http_of(n)))
            .header("accept", "text/event-stream")
            .header("authorization", &auth)
            .body(Full::new(Bytes::new()))
            .unwrap();
        let resp = match tokio::time::timeout(Duration::from_secs(10), h.request(req)).await {
            Ok(Ok(r)) if r.status() == 200 => r,
            other => {
                println!(
                    "stream: open on gw{n}: {:?}",
                    other.map(|r| r.map(|r| r.status()))
                );
                tokio::time::sleep(Duration::from_millis(500)).await;
                continue;
            }
        };
        out.lock().unwrap().opens += 1;
        let mut body = resp.into_body();
        let mut buf = String::new();
        loop {
            if stop.load(std::sync::atomic::Ordering::Relaxed) {
                return;
            }
            let f = match tokio::time::timeout(Duration::from_secs(2), body.frame()).await {
                Err(_) => continue,
                Ok(Some(Ok(f))) => f,
                Ok(_) => break,
            };
            let Ok(d) = f.into_data() else { continue };
            buf.push_str(&String::from_utf8_lossy(&d));
            while let Some(end) = buf.find("\n\n") {
                let block: String = buf.drain(..end + 2).collect();
                for line in block.lines() {
                    let Some(data) = line.strip_prefix("data: ") else {
                        continue;
                    };
                    let Ok(ev) = serde_json::from_str::<Value>(data.trim()) else {
                        continue;
                    };
                    // An error ends the stream (39803 when a unit held the
                    // merged feed back): it resumes after the last token.
                    if !ev["error"].is_null() || !ev["code"].is_null() {
                        println!("stream: gw{n} ended with {ev}");
                        continue;
                    }
                    if let Some(t) = ev["resume_token"].as_str().filter(|t| !t.is_empty()) {
                        t.clone_into(&mut last);
                    }
                    if ev["op"] != "heartbeat" {
                        out.lock().unwrap().events.push(ev);
                    }
                }
            }
        }
        println!("stream: ended on gw{n}; resuming");
    }
}

/// The account and balance a stream event gives (`None`: not a row's): the
/// key's `id`, and `bal` from the row image (`after`, an insert) or the
/// changed columns (`update`).
fn event_row(ev: &Value) -> Option<(i64, i64)> {
    let int = |v: &Value| {
        v.as_i64()
            .or_else(|| v.as_str().and_then(|s| s.parse().ok()))
    };
    let json = |f: &str| -> Option<Value> { serde_json::from_str(ev[f].as_str()?).ok() };
    let id = int(&json("key")?["id"])?;
    let bal = json("after")
        .and_then(|a| int(&a["bal"]))
        .or_else(|| json("update").and_then(|u| int(&u["bal"])))?;
    Some((id, bal))
}

/// A stream event's commit timestamp (a number, or a string of one).
fn event_hlc(ev: &Value) -> u64 {
    ev["commit_hlc"]
        .as_u64()
        .or_else(|| ev["commit_hlc"].as_str().and_then(|s| s.parse().ok()))
        .unwrap_or(0)
}

/// Waits (up to 120 s) for a bank stream to reach the table's final state
/// `fin`, then checks it: in commit order, at least one commit for every
/// two of the `ok` transfers. Returns the commits that came half (the
/// total isn't 64,000 once the commit's events are in): the caller checks
/// the table at their moments, then fails.
async fn check_bank_stream(
    stream: &std::sync::Mutex<Stream>,
    fin: &BTreeMap<i64, i64>,
    ok: u64,
    on: &str,
) -> Vec<u64> {
    const ACCOUNTS: i64 = 64;
    let mut halves = Vec::new();
    let deadline = Instant::now() + Duration::from_secs(120);
    let (events, opens) = loop {
        let (events, opens) = {
            let s = stream.lock().unwrap();
            (s.events.clone(), s.opens)
        };
        let mut state: BTreeMap<i64, i64> = (0..ACCOUNTS).map(|i| (i, 1000)).collect();
        for ev in &events {
            if let Some((id, bal)) = event_row(ev) {
                state.insert(id, bal);
            }
        }
        if state == *fin || Instant::now() >= deadline {
            if state != *fin {
                let off: Vec<String> = fin
                    .iter()
                    .filter(|(k, v)| state.get(*k) != Some(*v))
                    .map(|(k, v)| format!("{k}: {:?} want {v}", state.get(k)))
                    .collect();
                println!(
                    "stream on {on}: {} events, {opens} opens, not at the final state after 120 s: total {}, accounts off {off:?}",
                    events.len(),
                    state.values().sum::<i64>()
                );
            }
            break (events, opens);
        }
        tokio::time::sleep(Duration::from_millis(500)).await;
    };
    let mut state: BTreeMap<i64, i64> = (0..ACCOUNTS).map(|i| (i, 1000)).collect();
    let (mut commits, mut prev) = (0u64, 0u64);
    let mut was_whole = true;
    for (i, ev) in events.iter().enumerate() {
        // A schema change's event (the online DDL test) holds no row.
        if ev["op"] == "ddl" {
            println!("stream on {on}: event {i} is a DDL: {}", ev["ddl"]);
            continue;
        }
        let hlc = event_hlc(ev);
        assert!(
            hlc >= prev,
            "stream on {on}: event {i} goes back in commit order: {prev} then {ev}"
        );
        if hlc != prev {
            let sum: i64 = state.values().sum();
            // Reported once per break: a missing event keeps the total off
            // until a later commit writes its account again.
            let whole = sum == ACCOUNTS * 1000;
            if !whole && was_whole {
                for (j, e) in events.iter().enumerate().skip(i.saturating_sub(8)).take(12) {
                    println!("stream on {on}: around: event {j}: {e}");
                }
                println!(
                    "HALF: stream on {on}: before event {i} (commit {hlc}) the state totals {sum}: a transfer came half (commit {prev})"
                );
                halves.push(prev);
            }
            was_whole = whole;
            commits += 1;
            prev = hlc;
        }
        let (id, bal) =
            event_row(ev).unwrap_or_else(|| panic!("stream on {on}: event {i} has no row: {ev}"));
        if ev["op"] != "update" {
            println!("stream on {on}: event {i} is a {}: {ev}", ev["op"]);
        }
        state.insert(id, bal);
    }
    assert_eq!(state, *fin, "the stream's final state on {on}");
    println!(
        "stream on {on}: {} events, {commits} commits, {opens} opens, {} half",
        events.len(),
        halves.len()
    );
    assert!(
        commits * 2 >= ok,
        "the stream on {on} holds {commits} commits for {ok} transfers"
    );
    halves
}

/// A stream event's commit timestamp `hlc` as Unix milliseconds.
fn hlc_ms(hlc: u64) -> u64 {
    (hlc >> 32) * 1000 + ((hlc & 0xFFFF_FFFF) >> 16)
}

/// How one transfer attempt ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Sent {
    /// 200: committed.
    Done,
    /// The connection was refused: never ran.
    Refused,
    /// Anything else: it may or may not have committed.
    Unknown,
}

/// One transfer attempt, never retried (a retry of a transfer whose answer
/// was lost could apply it twice).
async fn transfer_once(h: &Http, n: u64, user: &str, q: &str) -> Sent {
    let p = var("SPRIG_LIVE_PASSWORD");
    let req = hyper::Request::post(format!("{}/v1/databases/nbk_db/sql:execute", http_of(n)))
        .header("content-type", "application/json")
        .header(
            "authorization",
            format!(
                "Basic {}",
                base64::engine::general_purpose::STANDARD.encode(format!("{user}:{p}"))
            ),
        )
        .body(Full::new(Bytes::from(
            json!({"sql": q, "max_rows": 10}).to_string(),
        )))
        .unwrap();
    match tokio::time::timeout(Duration::from_secs(60), h.request(req)).await {
        Ok(Ok(r)) => {
            let st = r.status().as_u16();
            let _ = r.into_body().collect().await;
            if st == 200 { Sent::Done } else { Sent::Unknown }
        }
        Ok(Err(e)) if e.is_connect() => Sent::Refused,
        _ => Sent::Unknown,
    }
}

/// Checks the table's final state against the transfers' ledger: the
/// committed ones applied once each, plus some subset of those whose
/// answer was lost. Returns what doesn't add up (a committed transfer
/// lost, or one applied that never was sent).
fn check_ledger(fin: &BTreeMap<i64, i64>, ledger: &[(i64, i64, i64, Sent)]) -> Vec<String> {
    let mut want: BTreeMap<i64, i64> = (0..64).map(|i| (i, 1000)).collect();
    let mut unknown = Vec::new();
    for &(a, b, amt, s) in ledger {
        match s {
            Sent::Done => {
                *want.get_mut(&a).unwrap() -= amt;
                *want.get_mut(&b).unwrap() += amt;
            }
            Sent::Unknown => unknown.push((a, b, amt)),
            Sent::Refused => {}
        }
    }
    let residual: BTreeMap<i64, i64> = fin
        .iter()
        .map(|(k, v)| (*k, v - want[k]))
        .filter(|(_, r)| *r != 0)
        .collect();
    println!(
        "ledger: {} committed, {} unknown, {} not sent; residual {residual:?}; unknown {unknown:?}",
        ledger.iter().filter(|t| t.3 == Sent::Done).count(),
        unknown.len(),
        ledger.iter().filter(|t| t.3 == Sent::Refused).count()
    );
    if residual.is_empty() {
        return Vec::new();
    }
    if unknown.len() <= 20 {
        for mask in 0u32..(1 << unknown.len()) {
            let mut r: BTreeMap<i64, i64> = BTreeMap::new();
            for (i, &(a, b, amt)) in unknown.iter().enumerate() {
                if mask & (1 << i) != 0 {
                    *r.entry(a).or_default() -= amt;
                    *r.entry(b).or_default() += amt;
                }
            }
            r.retain(|_, v| *v != 0);
            if r == residual {
                println!(
                    "ledger: the residual is {} of the unknown transfers",
                    mask.count_ones()
                );
                return Vec::new();
            }
        }
        return vec![format!(
            "LEDGER: the final state differs from the committed transfers by {residual:?}, which no subset of the {} unknown ones explains",
            unknown.len()
        )];
    }
    let touched: BTreeSet<i64> = unknown.iter().flat_map(|t| [t.0, t.1]).collect();
    let off: Vec<_> = residual.keys().filter(|k| !touched.contains(k)).collect();
    if off.is_empty() {
        Vec::new()
    } else {
        vec![format!(
            "LEDGER: accounts {off:?} differ from the committed transfers and no unknown transfer touched them: residual {residual:?}"
        )]
    }
}

/// A MySQL session on gateway `n` as `user` in `nbk_db` (`None`: it
/// didn't open within 10 s).
async fn bank_conn(n: u64, user: &str) -> Option<mysql_async::Conn> {
    let o = mysql_async::OptsBuilder::default()
        .ip_or_hostname("127.0.0.1")
        .tcp_port(u16::try_from(base() + 100 * n + 6).unwrap())
        .user(Some(user.to_owned()))
        .pass(Some(var("SPRIG_LIVE_PASSWORD")))
        .db_name(Some("nbk_db"))
        .ssl_opts(Some(
            mysql_async::SslOpts::default().with_danger_accept_invalid_certs(true),
        ))
        .prefer_socket(false);
    tokio::time::timeout(Duration::from_secs(10), mysql_async::Conn::new(o))
        .await
        .ok()?
        .ok()
}

/// The server's error code (0: the connection, not the server, failed).
fn server_code(e: &mysql_async::Error) -> u16 {
    match e {
        mysql_async::Error::Server(s) => s.code,
        _ => 0,
    }
}

/// Runs `q` on `c` within 60 s.
async fn run(c: &mut mysql_async::Conn, q: &str) -> Result<(), mysql_async::Error> {
    use mysql_async::prelude::Queryable as _;
    match tokio::time::timeout(Duration::from_secs(60), c.query_drop(q)).await {
        Ok(r) => r,
        Err(_) => Err(mysql_async::Error::Other("timed out".into())),
    }
}

/// Whether `xid` is listed by `XA RECOVER` on the tenant's leader
/// (`None`: no answer within 30 s).
async fn xa_listed(h: &Http, tenant: u64, user: &str, xid: &str) -> Option<bool> {
    use mysql_async::prelude::Queryable as _;
    let deadline = Instant::now() + Duration::from_secs(30);
    // Each gateway lists the branches whose record's unit it leads
    // (SE2198): ask the tenant's leader first, then every gateway.
    while Instant::now() < deadline {
        let first = leader_of(h, tenant).await;
        let mut answered = false;
        for n in std::iter::once(first).chain((1..=gateways()).filter(|g| *g != first)) {
            if let Some(mut c) = bank_conn(n, user).await
                && let Ok(Ok(rows)) = tokio::time::timeout(
                    Duration::from_secs(20),
                    c.query::<(i64, i64, i64, Vec<u8>), _>("XA RECOVER"),
                )
                .await
            {
                answered = true;
                if rows.iter().any(|r| r.3 == xid.as_bytes()) {
                    return Some(true);
                }
            }
        }
        if answered {
            return Some(false);
        }
        tokio::time::sleep(Duration::from_millis(300)).await;
    }
    None
}

/// How long an XA writer retries `XA COMMIT` of a prepared branch
/// (SE2292).
const XA_COMMIT_CAP: Duration = Duration::from_secs(120);

/// `XA ROLLBACK` of `xid` past the commit cap, on every gateway in turn,
/// retried for up to 60 s: what happened.
async fn xa_finish_bounded(user: &str, xid: &str) -> String {
    let t0 = Instant::now();
    let mut last = String::new();
    let mut tries = 0u64;
    while t0.elapsed() < Duration::from_secs(60) {
        tries += 1;
        if let Some(mut c) = bank_conn(tries % gateways() + 1, user).await {
            match run(&mut c, &format!("XA ROLLBACK '{xid}'")).await {
                Ok(()) => return format!("rolled back at try {tries}"),
                Err(e) if server_code(&e) == 1397 => {
                    return format!("1397 at try {tries} (not prepared any more): {e}");
                }
                Err(e) => last = e.to_string(),
            }
        }
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
    format!("not rolled back in 60 s ({tries} tries): {last}")
}

/// `XA ROLLBACK` of a branch whose `XA PREPARE` answer was lost (its
/// session died): on every gateway in turn, for up to 60 s, until one rolls
/// it back, or every gateway has answered 1397 for 5 s (it never got
/// prepared). While the unit holding its record changes leader, XA RECOVER
/// lists it on no gateway (each lists the units it leads, SE2198), so the
/// writer can't ask XA RECOVER whether it was prepared (s9 run 19).
async fn xa_rollback_unknown(user: &str, xid: &str) -> String {
    let t0 = Instant::now();
    let (mut tries, mut nota_since): (u64, Option<Instant>) = (0, None);
    let mut last = String::new();
    while t0.elapsed() < Duration::from_secs(60) {
        tries += 1;
        if let Some(mut c) = bank_conn(tries % gateways() + 1, user).await {
            match run(&mut c, &format!("XA ROLLBACK '{xid}'")).await {
                Ok(()) => return format!("lost prepare: rolled back at try {tries}"),
                Err(e) if server_code(&e) == 1397 => {
                    let since = *nota_since.get_or_insert_with(Instant::now);
                    if since.elapsed() >= Duration::from_secs(5) {
                        return format!(
                            "lost prepare: 1397 for 5 s ({tries} tries): never prepared"
                        );
                    }
                }
                Err(e) => {
                    nota_since = None;
                    last = e.to_string();
                }
            }
        }
        tokio::time::sleep(Duration::from_millis(300)).await;
    }
    format!("lost prepare: not rolled back in 60 s ({tries} tries): {last}")
}

/// What the XA writers saw.
#[derive(Debug, Default)]
struct XaStats {
    committed: u64,
    /// Committed after a retry of XA COMMIT (it was refused, or its session
    /// died, at first).
    retried: u64,
    /// Found prepared by XA RECOVER after their session died, then
    /// committed.
    recovered: u64,
    /// Refused before or at XA PREPARE (never prepared), by code.
    refused: BTreeMap<u16, u64>,
    /// XA COMMIT refusals, by code.
    commit_refusals: BTreeMap<u16, u64>,
    /// The first few XA COMMIT refusals' messages.
    commit_refusal_msgs: Vec<String>,
    /// Answered 1397 by the tenant's leader, committed through another
    /// gateway (SE2198).
    committed_elsewhere: u64,
    /// What happened to each branch that didn't simply commit (printed for
    /// a branch left prepared).
    notes: BTreeMap<String, String>,
}

/// A bank writer through XA branches (SE2195): each transfer runs as
/// `XA START` .. `UPDATE` .. `XA END` .. `XA PREPARE` on the tenant's
/// leader, stays prepared for up to 1.5 s (so the split's and the merge's
/// cutovers meet prepared branches), then `XA COMMIT`, retried on a new
/// session for up to 90 s: across the kill of the leader the branch must
/// still be there (`XA RECOVER`). A branch that stays uncommittable, or
/// vanishes, is a failure. Returns the ledger and the failures.
async fn xa_bank_writer(
    h: Http,
    tenant: u64,
    user: String,
    w: u64,
    stop: std::sync::Arc<std::sync::atomic::AtomicBool>,
    stats: std::sync::Arc<std::sync::Mutex<XaStats>>,
) -> (Vec<(i64, i64, i64, Sent)>, Vec<String>) {
    use std::fmt::Write as _;
    use std::sync::atomic::Ordering;
    let mut ledger = Vec::new();
    let mut failures = Vec::new();
    let mut x = w * 104_729 + 3;
    let pid = std::process::id() % 100_000;
    let mut seq = 0u64;
    while !stop.load(Ordering::Relaxed) {
        seq += 1;
        x = x
            .wrapping_mul(6_364_136_223_846_793_005)
            .wrapping_add(1_442_695_040_888_963_407);
        let a = (x >> 33) % 64;
        let b = (a + 1 + (x >> 40) % 63) % 64;
        let amt = 1 + (x >> 50) % 50;
        let hold_ms = (x >> 20) % 1500;
        let xid = format!("af4b{pid}w{w}n{seq}");
        let began = Instant::now();
        let entry = |s| (a.cast_signed(), b.cast_signed(), amt.cast_signed(), s);
        let n = leader_of(&h, tenant).await;
        let Some(mut c) = bank_conn(n, &user).await else {
            tokio::time::sleep(Duration::from_millis(300)).await;
            continue;
        };
        let q = format!(
            "UPDATE acct SET bal = bal + CASE WHEN id = {a} THEN -{amt} ELSE {amt} END WHERE id IN ({a}, {b})"
        );
        let mut done_steps = 0;
        let mut r = Ok(());
        for s in [
            format!("XA START '{xid}'"),
            q,
            format!("XA END '{xid}'"),
            format!("XA PREPARE '{xid}'"),
        ] {
            r = run(&mut c, &s).await;
            if r.is_err() {
                break;
            }
            done_steps += 1;
        }
        if let Err(e) = r {
            // Not prepared, or the session died around the prepare: the
            // branch counts only if XA RECOVER lists it.
            let code = server_code(&e);
            let mut note = format!("step {done_steps} failed at {:?}: {e}", began.elapsed());
            if code != 0 {
                let end = run(&mut c, &format!("XA END '{xid}'")).await;
                let rb = run(&mut c, &format!("XA ROLLBACK '{xid}'")).await;
                let _ = write!(
                    note,
                    "; XA END {:?}; XA ROLLBACK {:?}",
                    end.err().map(|e| e.to_string()),
                    rb.err().map(|e| e.to_string())
                );
            }
            drop(c);
            if code == 0 && done_steps == 3 {
                let rb = xa_rollback_unknown(&user, &xid).await;
                let _ = write!(note, "; {rb}");
            }
            stats.lock().unwrap().notes.insert(xid.clone(), note);
            match xa_listed(&h, tenant, &user, &xid).await {
                Some(false) => {
                    *stats.lock().unwrap().refused.entry(code).or_default() += 1;
                    ledger.push(entry(Sent::Refused));
                    tokio::time::sleep(Duration::from_millis(50)).await;
                    continue;
                }
                Some(true) => stats.lock().unwrap().recovered += 1,
                None => {
                    failures.push(format!(
                        "XA: {xid}: no XA RECOVER answer after step {done_steps} failed: {e}"
                    ));
                    ledger.push(entry(Sent::Unknown));
                    continue;
                }
            }
            let Some(fresh) = bank_conn(leader_of(&h, tenant).await, &user).await else {
                failures.push(format!(
                    "XA: {xid}: no session to commit it after the prepare"
                ));
                ledger.push(entry(Sent::Unknown));
                continue;
            };
            c = fresh;
        } else {
            tokio::time::sleep(Duration::from_millis(hold_ms)).await;
        }
        // Prepared: commit it, whatever happens to the session. Each
        // refused try waits longer (300 ms growing to 3 s), for up to
        // XA_COMMIT_CAP in all (SE2292).
        let t0 = Instant::now();
        let (mut tries, mut sent) = (0u32, false);
        let mut pause = Duration::from_millis(300);
        let mut seen: BTreeMap<u16, u32> = BTreeMap::new();
        let outcome = loop {
            tries += 1;
            match run(&mut c, &format!("XA COMMIT '{xid}'")).await {
                Ok(()) => break Sent::Done,
                Err(e) => {
                    let code = server_code(&e);
                    let last = format!("{e}");
                    if code == 1397 {
                        // Unknown XID here. A gateway lists a branch only
                        // while it leads the unit of the branch's record
                        // (SE2198): after a kill that unit may be led by
                        // another gateway than the tenant's unit. Try them.
                        let mut elsewhere = None;
                        for g in 1..=gateways() {
                            if let Some(mut o) = bank_conn(g, &user).await
                                && run(&mut o, &format!("XA COMMIT '{xid}'")).await.is_ok()
                            {
                                elsewhere = Some(g);
                                break;
                            }
                        }
                        if let Some(g) = elsewhere {
                            let mut s = stats.lock().unwrap();
                            s.committed_elsewhere += 1;
                            if s.commit_refusal_msgs.len() < 5 {
                                s.commit_refusal_msgs.push(format!(
                                    "{xid}: 1397 on the tenant's leader, committed on gw{g}"
                                ));
                            }
                            break Sent::Done;
                        }
                        stats.lock().unwrap().notes.insert(
                            xid.clone(),
                            format!("XA COMMIT try {tries}: 1397 (sent before: {sent}): {e}"),
                        );
                        // Committed by a try whose answer was lost, else the
                        // branch vanished.
                        if !sent {
                            failures.push(format!("XA: prepared branch {xid} vanished: {e}"));
                        }
                        break Sent::Unknown;
                    }
                    *seen.entry(code).or_default() += 1;
                    if code == 0 {
                        sent = true;
                    } else {
                        let mut s = stats.lock().unwrap();
                        *s.commit_refusals.entry(code).or_default() += 1;
                        if s.commit_refusal_msgs.len() < 5 {
                            s.commit_refusal_msgs
                                .push(format!("{xid} try {tries}: {last}"));
                        }
                    }
                    if t0.elapsed() > XA_COMMIT_CAP {
                        // What the client sees past the cap: a retryable
                        // refusal, the branch still prepared (XA RECOVER
                        // lists it), never half of it applied. It is
                        // rolled back so no row stays locked; its outcome
                        // counts as unknown in the ledger.
                        let listed = xa_listed(&h, tenant, &user, &xid).await;
                        let rolled = xa_finish_bounded(&user, &xid).await;
                        failures.push(format!(
                            "XA: prepared branch {xid} could not be committed in {XA_COMMIT_CAP:?} ({tries} tries, codes {seen:?}): {last}; listed by XA RECOVER after the cap: {listed:?}; rollback: {rolled}"
                        ));
                        stats.lock().unwrap().notes.insert(
                            xid.clone(),
                            format!("cap: {tries} tries, codes {seen:?}, listed {listed:?}, rollback {rolled}"),
                        );
                        break Sent::Unknown;
                    }
                    tokio::time::sleep(pause).await;
                    pause = (pause * 3 / 2).min(Duration::from_secs(3));
                    if code == 0
                        && let Some(n) = bank_conn(leader_of(&h, tenant).await, &user).await
                    {
                        c = n;
                    } else if last.contains("is in unit ")
                        && let Some(n) = bank_conn(u64::from(tries) % gateways() + 1, &user).await
                    {
                        // This gateway doesn't lead the branch's unit
                        // (SE2198): try the next one.
                        c = n;
                    }
                }
            }
        };
        if outcome == Sent::Done {
            let mut s = stats.lock().unwrap();
            s.committed += 1;
            if tries > 1 {
                s.retried += 1;
                // Per-retry record (SE2292): what each branch met before
                // it committed.
                s.notes.insert(
                    xid.clone(),
                    format!(
                        "committed at try {tries} after {:?}, codes {seen:?}",
                        t0.elapsed()
                    ),
                );
            }
        }
        ledger.push(entry(outcome));
    }
    (ledger, failures)
}

/// N2 M17's live gate (step 8, SE1946): a bank over a table split four
/// ways while transfers run, two of its shards merged back, then the
/// gateway leading the tenant killed and started again. The change stream,
/// read from before the first transfer and resumed across the kill, holds
/// every transfer whole and in commit order (applied in order, the total is
/// 64,000 at every commit), ending at the table's final state; restores to
/// 20 moments across the run each hold the same total. Two more writers
/// transfer through XA branches that stay prepared for a while, so the
/// cutovers meet prepared branches (SE2195): each branch commits, also
/// after the kill, and the ledger holds them too.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
#[ignore = "live: needs `stack.sh up 1|3` with SPRIG_LIVE_BACKUP_DIR, and SPRIG_LIVE_PORT, SPRIG_LIVE_TENANT, SPRIG_LIVE_USER, SPRIG_LIVE_PASSWORD, SPRIG_LIVE_ADMIN, SPRIG_LIVE_BIN, SPRIG_LIVE_STACK; tools/live/README.md"]
async fn the_m17_gate_a_bank_stays_whole_in_its_feed_and_restores() {
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::sync::{Arc, Mutex};
    const ACCOUNTS: i64 = 64;
    let h = http();
    // A tenant of its own: earlier tests leave idle shard units in the
    // shared one, and a merged feed waits on idle units this node doesn't
    // lead (SE1950).
    let name = format!("m8g{}", std::process::id() % 100_000);
    assert!(stack(&["tenant", &name]), "stack.sh tenant {name}");
    let user = format!("{name}.app");
    let tenant = tenant_id(&name);
    let home = leader_of(&h, tenant).await;
    sql_by(&h, home, &user, "-", "DROP DATABASE IF EXISTS nbk_db").await;
    sql_by(&h, home, &user, "-", "CREATE DATABASE nbk_db").await;
    let before = objects(&h, home, tenant).await;
    sql_by(&h, home, &user, "nbk_db", "CREATE TABLE acct (id BIGINT NOT NULL PRIMARY KEY, bal BIGINT NOT NULL, pad VARCHAR(200) NOT NULL)").await;
    let vals: Vec<String> = (0..ACCOUNTS)
        .map(|i| format!("({i}, 1000, '{}')", "p".repeat(150)))
        .collect();
    sql_by(
        &h,
        home,
        &user,
        "nbk_db",
        &format!("INSERT INTO acct (id, bal, pad) VALUES {}", vals.join(",")),
    )
    .await;
    let table = *objects(&h, home, tenant)
        .await
        .keys()
        .find(|o| !before.contains_key(o))
        .expect("the table's object");
    let (st, v) = admin(
        &h,
        home,
        "/admin/v1/engine/backups:take",
        &json!({"tenant": tenant}),
    )
    .await;
    assert_eq!(st, 200, "backup: {v}");
    // The streams, open before the first transfer: one on the tenant's
    // leader, one on a gateway that leads none of its units (SE2006).
    let stop_stream = Arc::new(AtomicBool::new(false));
    let streams = [false, true].map(|_| Arc::new(Mutex::new(Stream::default())));
    let readers: Vec<_> = [false, true]
        .into_iter()
        .zip(&streams)
        .map(|(on_follower, stream)| {
            tokio::spawn(bank_stream(
                h.clone(),
                tenant,
                user.clone(),
                on_follower,
                stop_stream.clone(),
                stream.clone(),
            ))
        })
        .collect();
    let t0 = Instant::now();
    while streams.iter().any(|s| s.lock().unwrap().opens == 0) {
        assert!(
            t0.elapsed() < Duration::from_secs(60),
            "a stream never opened"
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    tokio::time::sleep(Duration::from_secs(1)).await;
    // Transfers from 4 writers until the split, the merge and the kill are
    // done (and 20 s at least); moments taken all along.
    let stop = Arc::new(AtomicBool::new(false));
    let mut writers = Vec::new();
    for w in 0..4u64 {
        let (h, stop) = (h.clone(), stop.clone());
        let user = user.clone();
        writers.push(tokio::spawn(async move {
            let (mut ok, mut failed) = (0u64, 0u64);
            let mut ledger = Vec::new();
            let mut x = w * 7919 + 1;
            while !stop.load(Ordering::Relaxed) {
                x = x.wrapping_mul(6_364_136_223_846_793_005).wrapping_add(1_442_695_040_888_963_407);
                let a = (x >> 33) % 64;
                let b = (a + 1 + (x >> 40) % 63) % 64;
                let amt = 1 + (x >> 50) % 50;
                let q = format!("UPDATE acct SET bal = bal + CASE WHEN id = {a} THEN -{amt} ELSE {amt} END WHERE id IN ({a}, {b})");
                let s = transfer_once(&h, 1 + w % gateways(), &user, &q).await;
                ledger.push((a.cast_signed(), b.cast_signed(), amt.cast_signed(), s));
                if s == Sent::Done {
                    ok += 1;
                } else {
                    failed += 1;
                    tokio::time::sleep(Duration::from_millis(50)).await;
                }
            }
            (ok, failed, ledger)
        }));
    }
    // Transfers through XA branches (SE2195), on the tenant's leader.
    let xa_stats = Arc::new(Mutex::new(XaStats::default()));
    let xa_writers: Vec<_> = (0..2u64)
        .map(|w| {
            tokio::spawn(xa_bank_writer(
                h.clone(),
                tenant,
                user.clone(),
                w,
                stop.clone(),
                xa_stats.clone(),
            ))
        })
        .collect();
    // Cutovers seen waiting for a prepared branch (`shards:list`'s
    // `xa_hold`), all along.
    let xa_holds = Arc::new(Mutex::new(BTreeSet::<String>::new()));
    let hold_watch = {
        let (h, stop, seen) = (h.clone(), stop.clone(), xa_holds.clone());
        tokio::spawn(async move {
            while !stop.load(Ordering::Relaxed) {
                let n = leader_of(&h, tenant).await;
                let (_, v) = admin(
                    &h,
                    n,
                    "/admin/v1/engine/shards:list",
                    &json!({"tenant": tenant}),
                )
                .await;
                for j in v["jobs"].as_array().cloned().unwrap_or_default() {
                    if let Some(x) = j["xa_hold"]["xid"].as_str() {
                        seen.lock().unwrap().insert(format!("job {} {x}", j["job"]));
                    }
                }
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
        })
    };
    // A reader of the table's total all along (each read one snapshot):
    // a total other than 64,000 is a half commit readers saw.
    let sums = Arc::new(Mutex::new((0u64, Vec::<String>::new())));
    let checker = {
        let (h, stop, user, sums) = (h.clone(), stop.clone(), user.clone(), sums.clone());
        tokio::spawn(async move {
            while !stop.load(Ordering::Relaxed) {
                let n = leader_of(&h, tenant).await;
                let (st, v) = call(
                    &h,
                    "POST",
                    &format!("{}/v1/databases/nbk_db/sql:execute", http_of(n)),
                    Some((user.as_str(), var("SPRIG_LIVE_PASSWORD").as_str())),
                    &json!({"sql": "SELECT CAST(SUM(bal) AS CHAR), COUNT(*) FROM acct", "max_rows": 10}),
                )
                .await;
                if st == 200
                    && let Some(r) = rows(&v).first()
                {
                    let sum: i64 = text(&r[0]).parse().unwrap_or(-1);
                    let mut g = sums.lock().unwrap();
                    g.0 += 1;
                    if sum != ACCOUNTS * 1000 || num(&r[1]) != 64 {
                        println!(
                            "SUM: a read on gw{n} at {} saw total {sum}, {} rows",
                            now_ms(),
                            r[1]
                        );
                        g.1.push(format!("total {sum} at {}", now_ms()));
                    }
                } else {
                    tokio::time::sleep(Duration::from_millis(200)).await;
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
    };
    let moments = Arc::new(Mutex::new(Vec::new()));
    let stop_moments = Arc::new(AtomicBool::new(false));
    let clock = {
        let (m, s) = (moments.clone(), stop_moments.clone());
        tokio::spawn(async move {
            while !s.load(Ordering::Relaxed) {
                tokio::time::sleep(Duration::from_millis(400)).await;
                m.lock().unwrap().push(now_ms());
            }
        })
    };
    let started = Instant::now();
    tokio::time::sleep(Duration::from_secs(3)).await;
    // A split four ways mid-run.
    let (st, v) = admin(
        &h,
        home,
        "/admin/v1/engine/shards:split",
        &json!({"tenant": tenant, "object": table, "ways": 4}),
    )
    .await;
    assert_eq!(st, 200, "split: {v}");
    wait_retired(&h, home, tenant, v["job"].as_u64().unwrap()).await;
    println!("split cut over at {:?}", started.elapsed());
    // Two neighbouring shards merged back.
    let (_, list) = admin(
        &h,
        home,
        "/admin/v1/engine/shards:list",
        &json!({"tenant": tenant}),
    )
    .await;
    let map: Vec<u64> = list["objects"]
        .as_array()
        .unwrap()
        .iter()
        .find(|o| o["object"].as_u64() == Some(table))
        .and_then(|o| o["map"].as_array())
        .map(|m| m.iter().filter_map(|r| r["shard"].as_u64()).collect())
        .unwrap_or_default();
    assert!(map.len() >= 2, "the table's map after the split: {list}");
    let deadline = Instant::now() + Duration::from_secs(120);
    let job = loop {
        let (st, v) = admin(
            &h,
            home,
            "/admin/v1/engine/shards:merge",
            &json!({"tenant": tenant, "shards": [map[0], map[1]]}),
        )
        .await;
        if st == 200 {
            break v["job"].as_u64().unwrap();
        }
        assert!(
            Instant::now() < deadline
                && (v["retryable"] == true || v.to_string().contains("39470")),
            "merge of shards {} and {}: {st} {v}",
            map[0],
            map[1]
        );
        tokio::time::sleep(Duration::from_secs(1)).await;
    };
    wait_retired(&h, home, tenant, job).await;
    println!(
        "merge of shards {} and {} cut over at {:?}",
        map[0],
        map[1],
        started.elapsed()
    );
    // The gateway leading the tenant killed, and started again.
    let lead = leader_of(&h, tenant).await;
    assert!(stack(&["kill", &format!("gw{lead}")]), "kill gw{lead}");
    println!(
        "gw{lead} (the tenant's leader) killed at {:?}",
        started.elapsed()
    );
    tokio::time::sleep(Duration::from_secs(3)).await;
    assert!(stack(&["start", &format!("gw{lead}")]), "start gw{lead}");
    let deadline = Instant::now() + Duration::from_secs(90);
    while !answers(&h, lead).await {
        assert!(Instant::now() < deadline, "gw{lead} didn't come back");
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
    while started.elapsed() < Duration::from_secs(20) {
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
    tokio::time::sleep(Duration::from_secs(5)).await;
    stop.store(true, Ordering::Relaxed);
    let (mut ok, mut failed) = (0, 0);
    let mut ledger = Vec::new();
    for w in writers {
        let (o, f, l) = w.await.unwrap();
        ok += o;
        failed += f;
        ledger.extend(l);
    }
    let mut failures: Vec<String> = Vec::new();
    for w in xa_writers {
        let (l, f) = w.await.unwrap();
        ledger.extend(l);
        failures.extend(f);
    }
    hold_watch.await.unwrap();
    println!(
        "xa writers: {:?}; cutovers seen waiting for a prepared branch: {:?}",
        xa_stats.lock().unwrap(),
        xa_holds.lock().unwrap()
    );
    checker.await.unwrap();
    stop_moments.store(true, Ordering::Relaxed);
    clock.await.unwrap();
    {
        let g = sums.lock().unwrap();
        println!("sum checker: {} reads, {} not 64,000", g.0, g.1.len());
        failures.extend(g.1.iter().map(|s| format!("SUM: a read saw {s}")));
    }
    println!(
        "writers: {ok} transfers, {failed} refused, in {:?}",
        started.elapsed()
    );
    assert!(ok > 0, "no transfer went through");
    let home = leader_of(&h, tenant).await;
    let v = sql_by(&h, home, &user, "nbk_db", "SELECT id, bal FROM acct").await;
    let fin: BTreeMap<i64, i64> = rows(&v)
        .iter()
        .map(|r| {
            // A balance can go below zero (transfers aren't checked).
            let int = |v: &Value| {
                v.as_i64()
                    .or_else(|| v.as_str().and_then(|s| s.parse().ok()))
                    .unwrap_or_else(|| panic!("not a number: {v}"))
            };
            (int(&r[0]), int(&r[1]))
        })
        .collect();
    assert_eq!(
        (fin.values().sum::<i64>(), fin.len()),
        (ACCOUNTS * 1000, usize::try_from(ACCOUNTS).unwrap()),
        "the source after the bank"
    );
    failures.extend(check_ledger(&fin, &ledger));
    // Nothing of the XA writers is left prepared.
    {
        use mysql_async::prelude::Queryable as _;
        let pre = format!("af4b{}w", std::process::id() % 100_000);
        // Every gateway: each lists the branches whose record's unit it
        // leads (SE2198).
        let mut left: Vec<String> = Vec::new();
        for n in std::iter::once(home).chain((1..=gateways()).filter(|g| *g != home)) {
            if let Some(mut c) = bank_conn(n, &user).await
                && let Ok(rows) = c.query::<(i64, i64, i64, Vec<u8>), _>("XA RECOVER").await
            {
                left.extend(
                    rows.iter()
                        .map(|r| String::from_utf8_lossy(&r.3).into_owned())
                        .filter(|x| x.starts_with(&pre)),
                );
            } else {
                failures.push(format!("XA: XA RECOVER on gw{n} failed at the end"));
            }
        }
        left.sort();
        left.dedup();
        if !left.is_empty() {
            let st = xa_stats.lock().unwrap();
            let notes = &st.notes;
            let why: Vec<String> = left
                .iter()
                .map(|x| {
                    format!(
                        "{x}: {}",
                        notes
                            .get(x)
                            .map_or("committed, per the writer", String::as_str)
                    )
                })
                .collect();
            failures.push(format!("XA: branches left prepared: {why:?}"));
        }
    }
    // The streams: every transfer whole, in commit order, up to the final
    // state.
    let mut halves = Vec::new();
    for (stream, on) in streams.iter().zip(["the leader", "a follower"]) {
        let hs = check_bank_stream(stream, &fin, ok, on).await;
        failures.extend(
            hs.iter()
                .map(|c| format!("HALF in the stream on {on} at commit {c}")),
        );
        halves.extend(hs);
    }
    stop_stream.store(true, Ordering::Relaxed);
    for r in readers {
        let _ = r.await;
    }
    // The table at each half commit's moment (the archive's view: whole
    // there means the stream alone came half).
    let pid = std::process::id() % 10_000;
    for (i, c) in halves.iter().enumerate() {
        let m = hlc_ms(*c);
        for (j, at) in [m.saturating_sub(1), m, m + 1].into_iter().enumerate() {
            let (sum, n) =
                restore_bank(&h, tenant, &format!("{name}h{pid}x{i}y{j}"), at, None).await;
            println!(
                "HALF-MOMENT: commit {c} (ms {m}): the table at {at} holds sum {sum}, accounts {n}"
            );
        }
    }
    assert!(
        archive_failures(&h).await.is_empty(),
        "archive passes failed"
    );
    // Restores to 20 moments across the run.
    let moments = moments.lock().unwrap().clone();
    let mut x = u64::from(pid) | 1;
    let mut picked = BTreeSet::new();
    while picked.len() < 20.min(moments.len()) {
        x = x
            .wrapping_mul(6_364_136_223_846_793_005)
            .wrapping_add(1_442_695_040_888_963_407);
        picked.insert(moments[(x >> 33) as usize % moments.len()]);
    }
    // Each restored account must be as the table's change stream (on the
    // tenant's leader, checked above: whole, in commit order, up to the
    // final state) had it at the moment, not only total 64,000: a restore
    // that kept a split's or merge's source as of its cutover came back
    // whole but stale (SE2298).
    let events = streams[0].lock().unwrap().events.clone();
    for (i, m) in picked.iter().enumerate() {
        let as_name = format!("{name}m8{pid}x{i}");
        let (sum, n) = restore_bank(&h, tenant, &as_name, *m, None).await;
        let want = accounts_at(&events, (*m << 16) | 0xFFFF);
        let got = restored_accounts(&as_name).await;
        let off: Vec<String> = want
            .iter()
            .filter(|(id, bal)| got.get(id) != Some(bal))
            .map(|(id, bal)| format!("{id}: {:?} want {bal}", got.get(id)))
            .collect();
        println!(
            "moment {i} ({m}): sum {sum}, accounts {n}, off {}",
            off.len()
        );
        if (sum, n) != (ACCOUNTS * 1000, ACCOUNTS) {
            failures.push(format!(
                "moment {i} ({m}): a commit across shards came back half: {sum}, {n}"
            ));
        }
        if !off.is_empty() {
            failures.push(format!(
                "moment {i} ({m}): {} accounts differ from the stream at the moment: {:?}",
                off.len(),
                off.iter().take(6).collect::<Vec<_>>()
            ));
        }
    }
    assert!(failures.is_empty(), "the bank: {failures:#?}");
}

/// A change stream event's commit timestamp as the engine's (the API's HLC
/// is seconds << 32 | millisecond << 16 | counter).
fn cts_of_event(ev: &Value) -> u64 {
    let hlc = event_hlc(ev);
    let ms = (hlc >> 32) * 1000 + ((hlc & 0xFFFF_FFFF) >> 16);
    (ms << 16) | (hlc & 0xFFFF)
}

/// The accounts of `as_name`'s restored `nbk_db.acct`, read over MySQL on
/// gateway 1 as `<as_name>.app` (retried while the restored tenant's
/// login settles, up to 120 s).
async fn restored_accounts(as_name: &str) -> BTreeMap<i64, i64> {
    let addr = format!("127.0.0.1:{}", base() + 106);
    let (host, port) = addr.rsplit_once(':').unwrap();
    let deadline = Instant::now() + Duration::from_secs(120);
    loop {
        let o = mysql_async::OptsBuilder::default()
            .ip_or_hostname(host)
            .tcp_port(port.parse().unwrap())
            .user(Some(format!("{as_name}.app")))
            .pass(Some(var("SPRIG_LIVE_PASSWORD")))
            .ssl_opts(Some(
                mysql_async::SslOpts::default().with_danger_accept_invalid_certs(true),
            ))
            .prefer_socket(false);
        let r = async {
            let mut c = mysql_async::Conn::new(o).await?;
            mysql_async::prelude::Queryable::query::<(i64, String), _>(
                &mut c,
                "SELECT id, CAST(bal AS CHAR) FROM nbk_db.acct",
            )
            .await
        }
        .await;
        match r {
            Ok(v) => {
                return v
                    .into_iter()
                    .map(|(id, b)| (id, b.parse().unwrap_or(i64::MIN)))
                    .collect();
            }
            Err(e) => {
                assert!(
                    Instant::now() < deadline,
                    "reading {as_name} over MySQL: {e}"
                );
                tokio::time::sleep(Duration::from_millis(500)).await;
            }
        }
    }
}

/// The bank's accounts after the stream's events at or below commit
/// timestamp `upto`, applied in order to the starting balances.
fn accounts_at(events: &[Value], upto: u64) -> BTreeMap<i64, i64> {
    let mut acct: BTreeMap<i64, i64> = (0..64).map(|i| (i, 1000)).collect();
    for ev in events {
        if cts_of_event(ev) <= upto
            && let Some((id, bal)) = event_row(ev)
        {
            acct.insert(id, bal);
        }
    }
    acct
}

/// One cut for the newest state (SE2080): a backup taken "now" while
/// transfers run across a table split four ways (each a commit across
/// shard units), then a restore of the newest state while they still run.
/// The restore names its cut, at or after the backup's moment; every shard
/// is restored at that cut: each restored account equals the table's
/// change stream (read on the tenant's leader from before the first
/// transfer) applied up to the cut, and the total is exact. A refusal
/// while the units' archives catch up with the backup's moment is
/// retryable (39470, SE2081) and retried, as `sprigctl` does.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
#[ignore = "live: needs `stack.sh up 1|3` with SPRIG_LIVE_BACKUP_DIR, and SPRIG_LIVE_PORT, SPRIG_LIVE_PASSWORD, SPRIG_LIVE_ADMIN, SPRIG_LIVE_BIN, SPRIG_LIVE_STACK; tools/live/README.md"]
async fn a_backup_now_across_a_split_with_writes_in_flight_restores_at_one_cut() {
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::sync::{Arc, Mutex};
    const ACCOUNTS: i64 = 64;
    let h = http();
    // A tenant of its own (no idle units of earlier tests' tables).
    let name = format!("m17c{}", std::process::id() % 100_000);
    assert!(stack(&["tenant", &name]), "stack.sh tenant {name}");
    let user = format!("{name}.app");
    let tenant = tenant_id(&name);
    let home = leader_of(&h, tenant).await;
    sql_by(&h, home, &user, "-", "CREATE DATABASE nbk_db").await;
    let before = objects(&h, home, tenant).await;
    sql_by(&h, home, &user, "nbk_db", "CREATE TABLE acct (id BIGINT NOT NULL PRIMARY KEY, bal BIGINT NOT NULL, pad VARCHAR(200) NOT NULL)").await;
    let vals: Vec<String> = (0..ACCOUNTS)
        .map(|i| format!("({i}, 1000, '{}')", "p".repeat(150)))
        .collect();
    sql_by(
        &h,
        home,
        &user,
        "nbk_db",
        &format!("INSERT INTO acct (id, bal, pad) VALUES {}", vals.join(",")),
    )
    .await;
    let table = *objects(&h, home, tenant)
        .await
        .keys()
        .find(|o| !before.contains_key(o))
        .expect("the table's object");
    let (st, v) = admin(
        &h,
        home,
        "/admin/v1/engine/shards:split",
        &json!({"tenant": tenant, "object": table, "ways": 4}),
    )
    .await;
    assert_eq!(st, 200, "split: {v}");
    wait_retired(&h, home, tenant, v["job"].as_u64().unwrap()).await;
    // The table's change stream on the tenant's leader, open before the
    // first transfer.
    let stop_stream = Arc::new(AtomicBool::new(false));
    let stream = Arc::new(Mutex::new(Stream::default()));
    let reader = tokio::spawn(bank_stream(
        h.clone(),
        tenant,
        user.clone(),
        false,
        stop_stream.clone(),
        stream.clone(),
    ));
    let t0 = Instant::now();
    while stream.lock().unwrap().opens == 0 {
        assert!(
            t0.elapsed() < Duration::from_secs(60),
            "the stream never opened"
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    tokio::time::sleep(Duration::from_secs(1)).await;
    // Transfers across the shards from 4 writers until the restore is done.
    let stop = Arc::new(AtomicBool::new(false));
    let mut writers = Vec::new();
    for w in 0..4u64 {
        let (h, stop, user) = (h.clone(), stop.clone(), user.clone());
        writers.push(tokio::spawn(async move {
            let (mut ok, mut failed) = (0u64, 0u64);
            let mut x = w * 7919 + 3;
            while !stop.load(Ordering::Relaxed) {
                x = x.wrapping_mul(6_364_136_223_846_793_005).wrapping_add(1_442_695_040_888_963_407);
                let a = (x >> 33) % 64;
                let b = (a + 1 + (x >> 40) % 63) % 64;
                let amt = 1 + (x >> 50) % 50;
                let q = format!("UPDATE acct SET bal = bal + CASE WHEN id = {a} THEN -{amt} ELSE {amt} END WHERE id IN ({a}, {b})");
                if transfer_once(&h, 1 + w % gateways(), &user, &q).await == Sent::Done {
                    ok += 1;
                } else {
                    failed += 1;
                    tokio::time::sleep(Duration::from_millis(50)).await;
                }
            }
            (ok, failed)
        }));
    }
    tokio::time::sleep(Duration::from_secs(3)).await;
    // The backup, taken now, with transfers in flight.
    let (st, b) = admin(
        &h,
        home,
        "/admin/v1/engine/backups:take",
        &json!({"tenant": tenant}),
    )
    .await;
    assert_eq!(st, 200, "backup: {b}");
    let backup_ts = b["manifest"]["ts"].as_u64().expect("the backup's ts");
    let units = b["manifest"]["units"].as_array().map_or(0, Vec::len);
    assert!(units >= 5, "the tenant's unit and four shard units: {b}");
    println!("backup with transfers in flight: {units} units, ts {backup_ts}");
    tokio::time::sleep(Duration::from_secs(2)).await;
    // The newest state, restored while the transfers still run.
    let as_name = format!("{name}c");
    assert!(stack(&["tenant", &as_name]), "stack.sh tenant {as_name}");
    let into = tenant_id(&as_name);
    let body = json!({"tenant": tenant, "into": into, "replace": true});
    let deadline = Instant::now() + Duration::from_secs(180);
    let mut refused = 0u32;
    let report = loop {
        let (st, v) = admin(&h, 1, "/admin/v1/engine/backups:restore", &body).await;
        if st == 200 {
            break v;
        }
        assert!(
            Instant::now() < deadline && (st == 0 || v["retryable"] == true),
            "restore of the newest state: {st} {v}"
        );
        if refused.is_multiple_of(10) {
            println!("restore refused (retrying): {st} {v}");
        }
        refused += 1;
        tokio::time::sleep(Duration::from_secs(1)).await;
    };
    let restored_at = Instant::now();
    stop.store(true, Ordering::Relaxed);
    let mut transfers = 0;
    for w in writers {
        let (ok, failed) = w.await.unwrap();
        println!("writer: {ok} transfers, {failed} refused");
        transfers += ok;
    }
    let cut = report["cut"]
        .as_u64()
        .unwrap_or_else(|| panic!("the restore names no cut: {report}"));
    println!(
        "restored the newest state after {refused} refusals: cut {cut} ({} ms after the backup's ts), units {}",
        (cut >> 16).saturating_sub(backup_ts >> 16),
        report["units"]
    );
    assert!(
        cut >= backup_ts,
        "the cut {cut} is before the backup's ts {backup_ts}: {report}"
    );
    assert!(transfers > 0, "no transfer ran");
    // The stream reaches the table's final state.
    let fin: BTreeMap<i64, i64> = rows(
        &sql_by(
            &h,
            home,
            &user,
            "nbk_db",
            "SELECT id, CAST(bal AS CHAR) FROM acct",
        )
        .await,
    )
    .iter()
    .map(|r| (num(&r[0]).cast_signed(), text(&r[1]).parse().unwrap()))
    .collect();
    let t0 = Instant::now();
    loop {
        let events = stream.lock().unwrap().events.clone();
        if accounts_at(&events, u64::MAX) == fin {
            break;
        }
        assert!(
            t0.elapsed() < Duration::from_secs(120),
            "the stream didn't reach the table's final state ({} events)",
            events.len()
        );
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
    stop_stream.store(true, Ordering::Relaxed);
    let _ = reader.await;
    let events = stream.lock().unwrap().events.clone();
    let want = accounts_at(&events, cut);
    let after = events.iter().filter(|e| cts_of_event(e) > cut).count();
    println!(
        "stream: {} events, {after} after the cut; the restore took {:?} before the writers stopped",
        events.len(),
        restored_at.elapsed()
    );
    assert!(
        after > 0,
        "no transfer came after the cut: the writes weren't in flight"
    );
    let got = restored_accounts(&as_name).await;
    let total: i64 = got.values().sum();
    assert_eq!(
        (total, got.len()),
        (ACCOUNTS * 1000, usize::try_from(ACCOUNTS).unwrap()),
        "the restored bank's total and accounts: a commit across shards came back half"
    );
    let off: Vec<String> = want
        .iter()
        .filter(|(id, bal)| got.get(id) != Some(bal))
        .map(|(id, bal)| format!("account {id}: restored {:?}, {bal} at the cut", got.get(id)))
        .collect();
    assert!(
        off.is_empty(),
        "shards restored at another cut than {cut}: {off:?}"
    );
}

/// Gateway `n`'s view of `unit` from its units route (leader, applied
/// index, role), for the report.
async fn unit_view(h: &Http, n: u64, unit: u64) -> String {
    let (st, v) = call(
        h,
        "GET",
        &format!("{}/admin/v1/engine/units", http_of(n)),
        None,
        &Value::Null,
    )
    .await;
    let u = v["units"]
        .as_array()
        .and_then(|a| a.iter().find(|u| u["unit"].as_u64() == Some(unit)).cloned());
    format!(
        "gw{n} ({st}): {}",
        u.map_or_else(|| "not held".into(), |u| u.to_string())
    )
}

/// Restores the newest state of `tenant` into `into` on gateway 1,
/// retrying while refused as retryable (up to three minutes).
async fn restore_newest(h: &Http, tenant: u64, into: u64) {
    let body = json!({"tenant": tenant, "into": into, "replace": true});
    let deadline = Instant::now() + Duration::from_secs(180);
    loop {
        let (st, v) = admin(h, 1, "/admin/v1/engine/backups:restore", &body).await;
        if st == 200 {
            return;
        }
        assert!(
            Instant::now() < deadline
                && (st == 0 || v["retryable"] == true || v.to_string().contains("retry")),
            "restore into {into}: {st} {v}"
        );
        tokio::time::sleep(Duration::from_secs(1)).await;
    }
}

/// A tenant restored just before the gateway that restored it is killed
/// reads its catalog on every gateway after the restart, and the archive
/// passes read its settings (SE2150: once, gw1's archive pass after such a
/// kill failed the restored tenant with 39301/39070 "catalog format isn't
/// in its catalog records").
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "live: needs `stack.sh up 1|3` with SPRIG_LIVE_BACKUP_DIR, and SPRIG_LIVE_PORT, SPRIG_LIVE_TENANT, SPRIG_LIVE_USER, SPRIG_LIVE_PASSWORD, SPRIG_LIVE_ADMIN, SPRIG_LIVE_BIN, SPRIG_LIVE_STACK; tools/live/README.md"]
async fn a_tenant_restored_just_before_a_kill_reads_its_catalog_everywhere() {
    let h = http();
    let name = var("SPRIG_LIVE_TENANT");
    let tenant = tenant_id(&name);
    let home = leader_of(&h, tenant).await;
    sql(&h, home, "-", "DROP DATABASE IF EXISTS nrk_db").await;
    sql(&h, home, "-", "CREATE DATABASE nrk_db").await;
    sql(
        &h,
        home,
        "nrk_db",
        "CREATE TABLE t (id BIGINT NOT NULL PRIMARY KEY, v BIGINT NOT NULL)",
    )
    .await;
    sql(
        &h,
        home,
        "nrk_db",
        "INSERT INTO t (id, v) VALUES (1, 1), (2, 2), (3, 3)",
    )
    .await;
    let (st, v) = admin(
        &h,
        home,
        "/admin/v1/engine/backups:take",
        &json!({"tenant": tenant}),
    )
    .await;
    assert_eq!(st, 200, "backup: {v}");
    let pid = std::process::id() % 10_000;
    let rounds: u64 = std::env::var("SPRIG_LIVE_RK_ROUNDS")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(3);
    let mut restored = Vec::new();
    for r in 0..rounds {
        // One restore finished just before the kill, one under way at it.
        let a = format!("{name}rk{pid}a{r}");
        assert!(stack(&["tenant", &a]), "stack.sh tenant {a}");
        restore_newest(&h, tenant, tenant_id(&a)).await;
        let b = format!("{name}rk{pid}b{r}");
        assert!(stack(&["tenant", &b]), "stack.sh tenant {b}");
        let body = json!({"tenant": tenant, "into": tenant_id(&b), "replace": true});
        let run = {
            let h = h.clone();
            tokio::spawn(
                async move { admin(&h, 1, "/admin/v1/engine/backups:restore", &body).await },
            )
        };
        let kill_ms = [300, 0, 800, 1500][(r % 4) as usize];
        tokio::time::sleep(Duration::from_millis(kill_ms)).await;
        assert!(stack(&["kill", "gw1"]), "kill gw1");
        let (st, _) = run.await.unwrap_or((0, Value::Null));
        assert!(stack(&["start", "gw1"]), "start gw1");
        let deadline = Instant::now() + Duration::from_secs(90);
        while !answers(&h, 1).await {
            assert!(Instant::now() < deadline, "gw1 didn't come back");
            tokio::time::sleep(Duration::from_millis(500)).await;
        }
        println!("round {r}: gw1 killed {kill_ms} ms into the restore into {b} ({st})");
        if st != 200 {
            restore_newest(&h, tenant, tenant_id(&b)).await;
        }
        restored.push(a);
        restored.push(b);
    }
    readable_everywhere(&h, &restored, "nrk_db", "SELECT COUNT(*) FROM t", 3).await;
}

/// The tenants of `restored` that don't answer `count_sql` (a count) with
/// `want` on gateway `n`, with every gateway's view of their units.
async fn unreadable(
    h: &Http,
    n: u64,
    restored: &[String],
    db: &str,
    count_sql: &str,
    want: u64,
) -> Vec<String> {
    let mut bad = Vec::new();
    for t in restored {
        let unit = tenant_id(t);
        let (st, v) = sql_as(h, n, &format!("{t}.app"), db, count_sql).await;
        if st != 200 || rows(&v).first().map(|r| num(&r[0])) != Some(want) {
            let mut views = Vec::new();
            for m in 1..=gateways() {
                views.push(unit_view(h, m, unit).await);
            }
            bad.push(format!("{t} ({unit}) on gw{n}: {st} {v}; units: {views:?}"));
        }
    }
    bad
}

/// Every tenant of `restored` answers `count_sql` (a count) with `want` on
/// every gateway, and every gateway's archive pass reads their settings.
/// Then the other gateways are drained, so gateway 1 (the one the tests
/// kill) leads every unit and reads its own copy of each (its catalog
/// records and rows): a copy that lost what was applied before a kill
/// shows here, not only once a later failover hands it a unit.
async fn readable_everywhere(h: &Http, restored: &[String], db: &str, count_sql: &str, want: u64) {
    let mut bad = Vec::new();
    for n in 1..=gateways() {
        bad.extend(unreadable(h, n, restored, db, count_sql, want).await);
    }
    let mut archive = archive_failures(h).await;
    if gateways() > 1 {
        let drain = json!({"deadline_seconds": 30, "reason": "backup_units_live: gw1 leads all"});
        for n in 2..=gateways() {
            let (st, v) = admin(h, n, "/admin/v1/engine/drain", &drain).await;
            println!("drain gw{n}: {st} {v}");
        }
        for t in restored {
            let unit = tenant_id(t);
            println!("gw1 leads: {}", unit_view(h, 1, unit).await);
        }
        bad.extend(unreadable(h, 1, restored, db, count_sql, want).await);
        let (st, v) = admin(h, 1, "/admin/v1/engine/backups:archive", &json!({})).await;
        println!("archive pass on gw1 leading all: {st} {v}");
        if v["failed"].as_array().is_some_and(|f| !f.is_empty()) {
            archive.push(format!("gw1 leading all: {v}"));
        }
        for n in 2..=gateways() {
            let (st, _) = admin(h, n, "/admin/v1/engine/undrain", &json!({})).await;
            assert_eq!(st, 200, "undrain gw{n}");
        }
    }
    assert!(
        bad.is_empty() && archive.is_empty(),
        "restored tenants unreadable: {bad:#?}; archive passes failed: {archive:#?}"
    );
}

/// Declares durable queue `queue` in database (virtual host) `db` over AMQP
/// on gateway `n`, as `user`.
async fn declare_queue(n: u64, user: &str, db: &str, queue: &str) {
    use lapin::options::QueueDeclareOptions;
    use lapin::types::FieldTable;
    let url = format!(
        "amqp://{user}:{}@127.0.0.1:{}/{db}",
        var("SPRIG_LIVE_PASSWORD"),
        base() + 100 * n + 5
    );
    let conn = lapin::Connection::connect(&url, lapin::ConnectionProperties::default())
        .await
        .unwrap_or_else(|e| panic!("AMQP connect to gw{n} as {user}: {e}"));
    let ch = conn.create_channel().await.unwrap();
    ch.queue_declare(
        queue.into(),
        QueueDeclareOptions {
            durable: true,
            ..QueueDeclareOptions::default()
        },
        FieldTable::default(),
    )
    .await
    .unwrap_or_else(|e| panic!("declaring queue {queue}: {e}"));
    drop(conn.close(200, "done".into()).await);
}

/// The records of stream `nbk_db.ev` as `user` reads them on gateway `n`:
/// partition -> offset -> value (retried while a restored tenant's login
/// settles, up to 120 s).
async fn stream_records(h: &Http, n: u64, user: &str) -> BTreeMap<u64, BTreeMap<u64, String>> {
    let deadline = Instant::now() + Duration::from_secs(120);
    loop {
        let (st, v) = sql_as(
            h,
            n,
            user,
            "nbk_db",
            "SELECT partition_no, offset_no, value FROM ev",
        )
        .await;
        if st == 200 {
            let mut out: BTreeMap<u64, BTreeMap<u64, String>> = BTreeMap::new();
            for r in rows(&v) {
                // `value` is a LONGBLOB: base64 over HTTP.
                let raw = text(&r[2]);
                let value = base64::engine::general_purpose::STANDARD
                    .decode(&raw)
                    .map_or(raw, |b| String::from_utf8_lossy(&b).into_owned());
                out.entry(num(&r[0])).or_default().insert(num(&r[1]), value);
            }
            return out;
        }
        assert!(Instant::now() < deadline, "reading ev as {user}: {st} {v}");
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
}

/// SE2350, SE2351: moments during and after online schema changes of a
/// table split four ways, while transfers and stream appends run. An index
/// build's entries and a copying ALTER's next generation are `Ingest`
/// split commands in the shard units, with no versioned write of their
/// own; a partition group's stream appends have none either. The old
/// replay held such entries for a later versioned entry at or below the
/// moment and dropped them, so a moment after the rewrite lost the rows of
/// every shard that took no write between its backfill and the moment, a
/// moment after the index build lost its entries there, and the streams
/// came back as of the backup. Each restored moment must hold every
/// account as the table's change stream had it at the moment; once the
/// index is public, a read through it the same 64 accounts and total; and
/// each stream partition the source's records at the same offsets, from
/// offset 0, with every record acknowledged before the moment and none
/// sent after it.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
#[ignore = "live: needs `stack.sh up 1|3` with SPRIG_LIVE_BACKUP_DIR, and SPRIG_LIVE_PORT, SPRIG_LIVE_PASSWORD, SPRIG_LIVE_ADMIN, SPRIG_LIVE_BIN, SPRIG_LIVE_STACK; tools/live/README.md"]
#[allow(clippy::similar_names, clippy::items_after_statements)] // one checker per model
async fn moments_during_and_after_online_ddl_on_a_split_table_restore_at_the_moment() {
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::sync::{Arc, Mutex};
    const ACCOUNTS: i64 = 64;
    let h = http();
    let name = format!("m8d{}", std::process::id() % 100_000);
    assert!(stack(&["tenant", &name]), "stack.sh tenant {name}");
    let user = format!("{name}.app");
    let tenant = tenant_id(&name);
    let home = leader_of(&h, tenant).await;
    sql_by(&h, home, &user, "-", "DROP DATABASE IF EXISTS nbk_db").await;
    sql_by(&h, home, &user, "-", "CREATE DATABASE nbk_db").await;
    let before = objects(&h, home, tenant).await;
    sql_by(&h, home, &user, "nbk_db", "CREATE TABLE acct (id BIGINT NOT NULL PRIMARY KEY, bal BIGINT NOT NULL, pad VARCHAR(200) NOT NULL)").await;
    let vals: Vec<String> = (0..ACCOUNTS)
        .map(|i| format!("({i}, 1000, '{}')", "p".repeat(150)))
        .collect();
    sql_by(
        &h,
        home,
        &user,
        "nbk_db",
        &format!("INSERT INTO acct (id, bal, pad) VALUES {}", vals.join(",")),
    )
    .await;
    let table = *objects(&h, home, tenant)
        .await
        .keys()
        .find(|o| !before.contains_key(o))
        .expect("the table's object");
    sql_by(&h, home, &user, "nbk_db", "CREATE STREAM ev PARTITIONS 3").await;
    // A plain queue is declared over AMQP (SQL's CREATE QUEUE defines only
    // FOR EACH TENANT queues); the declaration is in the tenant's catalog.
    declare_queue(home, &user, "nbk_db", "jobs").await;
    // Tables a TRUNCATE and a DROP empty mid-run (SE2350: their rows go by
    // a generation switch and versioned deletes, so a moment after either
    // holds none of them).
    for t in ["side_t", "side_d"] {
        sql_by(
            &h,
            home,
            &user,
            "nbk_db",
            &format!("CREATE TABLE {t} (id BIGINT NOT NULL PRIMARY KEY, v VARCHAR(20) NOT NULL)"),
        )
        .await;
        let vals: Vec<String> = (0..50).map(|i| format!("({i}, 'old{i}')")).collect();
        sql_by(
            &h,
            home,
            &user,
            "nbk_db",
            &format!("INSERT INTO {t} (id, v) VALUES {}", vals.join(",")),
        )
        .await;
    }
    let (st, v) = admin(
        &h,
        home,
        "/admin/v1/engine/shards:split",
        &json!({"tenant": tenant, "object": table, "ways": 4}),
    )
    .await;
    assert_eq!(st, 200, "split: {v}");
    wait_retired(&h, home, tenant, v["job"].as_u64().unwrap()).await;
    let (st, v) = admin(
        &h,
        home,
        "/admin/v1/engine/backups:take",
        &json!({"tenant": tenant}),
    )
    .await;
    assert_eq!(st, 200, "backup: {v}");
    let stop_stream = Arc::new(AtomicBool::new(false));
    let stream = Arc::new(Mutex::new(Stream::default()));
    let reader = tokio::spawn(bank_stream(
        h.clone(),
        tenant,
        user.clone(),
        false,
        stop_stream.clone(),
        stream.clone(),
    ));
    let t0 = Instant::now();
    while stream.lock().unwrap().opens == 0 {
        assert!(
            t0.elapsed() < Duration::from_secs(60),
            "the stream never opened"
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    tokio::time::sleep(Duration::from_secs(1)).await;
    let stop = Arc::new(AtomicBool::new(false));
    let mut writers = Vec::new();
    for w in 0..3u64 {
        let (h, stop, user) = (h.clone(), stop.clone(), user.clone());
        writers.push(tokio::spawn(async move {
            let mut ok = 0u64;
            let mut x = w * 7919 + 1;
            while !stop.load(Ordering::Relaxed) {
                x = x.wrapping_mul(6_364_136_223_846_793_005).wrapping_add(1_442_695_040_888_963_407);
                let a = (x >> 33) % 64;
                let b = (a + 1 + (x >> 40) % 63) % 64;
                let amt = 1 + (x >> 50) % 50;
                let q = format!("UPDATE acct SET bal = bal + CASE WHEN id = {a} THEN -{amt} ELSE {amt} END WHERE id IN ({a}, {b})");
                if transfer_once(&h, 1 + w % gateways(), &user, &q).await == Sent::Done {
                    ok += 1;
                } else {
                    tokio::time::sleep(Duration::from_millis(50)).await;
                }
            }
            ok
        }));
    }
    // Stream appends, one record each, never retried: (value, sent, acked).
    let appended = Arc::new(Mutex::new(Vec::<(String, u64, Option<u64>)>::new()));
    let appender = {
        let (h, stop, user, appended) = (h.clone(), stop.clone(), user.clone(), appended.clone());
        tokio::spawn(async move {
            let mut n = 0u64;
            while !stop.load(Ordering::Relaxed) {
                let value = format!("r{n}");
                let q = format!(
                    "INSERT INTO ev (key, value, partition_no) VALUES ('k{n}', '{value}', {})",
                    n % 3
                );
                let sent = now_ms();
                let s = transfer_once(&h, 1 + n % gateways(), &user, &q).await;
                let acked = (s == Sent::Done).then(now_ms);
                appended.lock().unwrap().push((value, sent, acked));
                n += 1;
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
    };
    // Queue messages published, and taken and acknowledged one at a time
    // behind them (SE2353): (body, publish sent, publish acknowledged,
    // taken at, ack done).
    type Q = (String, u64, Option<u64>, Option<u64>, Option<u64>);
    let queued = Arc::new(Mutex::new(Vec::<Q>::new()));
    let queuer = {
        let (h, stop, user, queued) = (h.clone(), stop.clone(), user.clone(), queued.clone());
        tokio::spawn(async move {
            let mut n = 0u64;
            while !stop.load(Ordering::Relaxed) {
                // At most 800 messages waiting, so one browse (up to 1,000)
                // sees every one at any moment.
                let waiting = queued
                    .lock()
                    .unwrap()
                    .iter()
                    .filter(|e| e.2.is_some() && e.4.is_none())
                    .count();
                if waiting < 800 {
                    let body = format!("j{n}");
                    let q =
                        format!("CALL sprig.mq_publish('', 'jobs', '{body}', NULL, 0, 'nbk_db')");
                    let sent = now_ms();
                    let ok = transfer_once(&h, 1 + n % gateways(), &user, &q).await == Sent::Done;
                    queued
                        .lock()
                        .unwrap()
                        .push((body, sent, ok.then(now_ms), None, None));
                }
                // Every other round (every round when 800 wait), one message
                // taken and acknowledged.
                if n % 2 == 1 || waiting >= 800 {
                    let taken = now_ms();
                    let (st, v) = sql_as(
                        &h,
                        leader_of(&h, tenant).await,
                        &user,
                        "nbk_db",
                        "CALL sprig.mq_get('jobs', 1, 60000, 'nbk_db')",
                    )
                    .await;
                    if st == 200
                        && let Some(r) = rows(&v).first()
                    {
                        // delivery_token, body, ...
                        let (token, got) = (text(&r[0]), text(&r[1]));
                        let (st, _) = sql_as(
                            &h,
                            leader_of(&h, tenant).await,
                            &user,
                            "nbk_db",
                            &format!("CALL sprig.mq_ack('{token}')"),
                        )
                        .await;
                        let done = (st == 200).then(now_ms);
                        let mut g = queued.lock().unwrap();
                        if let Some(e) = g.iter_mut().find(|e| e.0 == got) {
                            e.3 = Some(taken);
                            e.4 = done;
                        }
                    }
                }
                n += 1;
                tokio::time::sleep(Duration::from_millis(30)).await;
            }
        })
    };
    let moments = Arc::new(Mutex::new(Vec::new()));
    let stop_moments = Arc::new(AtomicBool::new(false));
    let clock = {
        let (m, s) = (moments.clone(), stop_moments.clone());
        tokio::spawn(async move {
            while !s.load(Ordering::Relaxed) {
                tokio::time::sleep(Duration::from_millis(250)).await;
                m.lock().unwrap().push(now_ms());
            }
        })
    };
    tokio::time::sleep(Duration::from_secs(2)).await;
    let ddl = |q: &'static str| {
        let (h, user) = (h.clone(), user.clone());
        async move {
            let n = leader_of(&h, tenant).await;
            let t = (now_ms(), Instant::now());
            sql_by(&h, n, &user, "nbk_db", q).await;
            println!("{q}: {:?}", t.1.elapsed());
            (t.0, now_ms())
        }
    };
    let ix = ddl("ALTER TABLE acct ADD INDEX ib (bal)").await;
    let tr = ddl("TRUNCATE TABLE side_t").await;
    tokio::time::sleep(Duration::from_secs(2)).await;
    let rw = ddl("ALTER TABLE acct MODIFY COLUMN pad CHAR(180) NOT NULL DEFAULT ''").await;
    let dr = ddl("DROP TABLE side_d").await;
    tokio::time::sleep(Duration::from_secs(3)).await;
    stop.store(true, Ordering::Relaxed);
    let mut ok = 0;
    for w in writers {
        ok += w.await.unwrap();
    }
    appender.await.unwrap();
    queuer.await.unwrap();
    stop_moments.store(true, Ordering::Relaxed);
    clock.await.unwrap();
    assert!(ok > 0, "no transfer went through");
    let home = leader_of(&h, tenant).await;
    let v = sql_by(&h, home, &user, "nbk_db", "SELECT id, bal FROM acct").await;
    let int = |v: &Value| {
        v.as_i64()
            .or_else(|| v.as_str().and_then(|s| s.parse().ok()))
            .unwrap_or_else(|| panic!("not a number: {v}"))
    };
    let fin: BTreeMap<i64, i64> = rows(&v).iter().map(|r| (int(&r[0]), int(&r[1]))).collect();
    assert_eq!(
        (fin.values().sum::<i64>(), fin.len()),
        (ACCOUNTS * 1000, usize::try_from(ACCOUNTS).unwrap()),
        "the source after the run"
    );
    let mut failures: Vec<String> = check_bank_stream(&stream, &fin, ok, "the leader")
        .await
        .iter()
        .map(|c| format!("HALF in the stream at commit {c}"))
        .collect();
    stop_stream.store(true, Ordering::Relaxed);
    let _ = reader.await;
    let source = stream_records(&h, home, &user).await;
    let appended = appended.lock().unwrap().clone();
    let queued = queued.lock().unwrap().clone();
    println!(
        "queue: {} published, {} acknowledged; truncate {tr:?}, drop {dr:?}",
        queued.iter().filter(|q| q.2.is_some()).count(),
        queued.iter().filter(|q| q.4.is_some()).count()
    );
    println!(
        "{ok} transfers, {} appends ({} acknowledged), stream {:?}; index build {ix:?}, rewrite {rw:?}",
        appended.len(),
        appended.iter().filter(|a| a.2.is_some()).count(),
        source
            .iter()
            .map(|(p, r)| (*p, r.len()))
            .collect::<Vec<_>>()
    );
    assert!(
        archive_failures(&h).await.is_empty(),
        "archive passes failed"
    );
    // Moments from just before the index build to after the rewrite:
    // about 14, evenly spread.
    let all: Vec<u64> = moments
        .lock()
        .unwrap()
        .iter()
        .copied()
        .filter(|m| *m + 500 >= ix.0 && *m <= dr.1 + 2_500)
        .collect();
    let step = all.len().div_ceil(14).max(1);
    let picked: Vec<u64> = all.iter().copied().step_by(step).collect();
    let events = stream.lock().unwrap().events.clone();
    let pid = std::process::id() % 10_000;
    for (i, m) in picked.iter().enumerate() {
        let as_name = format!("{name}d{pid}x{i}");
        let phase = match *m {
            m if m < ix.0 => "before",
            m if m <= ix.1 => "index build",
            m if m < rw.0 => "between",
            m if m <= rw.1 => "rewrite",
            _ => "after",
        };
        let (sum, n) = restore_bank(&h, tenant, &as_name, *m, None).await;
        let want = accounts_at(&events, (*m << 16) | 0xFFFF);
        let got = restored_accounts(&as_name).await;
        let off: Vec<String> = want
            .iter()
            .filter(|(id, bal)| got.get(id) != Some(bal))
            .map(|(id, bal)| format!("{id}: {:?} want {bal}", got.get(id)))
            .collect();
        let ruser = format!("{as_name}.app");
        // Through the index, once it is public.
        let mut through = String::from("-");
        if *m > ix.1 {
            let v = sql_by(&h, 1, &ruser, "nbk_db", "SELECT COUNT(*), CAST(SUM(bal) AS CHAR) FROM acct FORCE INDEX (ib) WHERE bal > -1000000000").await;
            let r = rows(&v);
            let (c, s) = (num(&r[0][0]), text(&r[0][1]));
            through = format!("{c} {s}");
            if (c, s.as_str()) != (64, (ACCOUNTS * 1000).to_string().as_str()) {
                failures.push(format!(
                    "moment {i} ({m}, {phase}): through the index {c} rows, sum {s}"
                ));
            }
        }
        // The stream: a prefix of the source's records in each partition,
        // with every record acknowledged before the moment and none sent
        // after it.
        let rs = stream_records(&h, 1, &ruser).await;
        let mut stream_off = Vec::new();
        for (p, recs) in &rs {
            let src = source.get(p).cloned().unwrap_or_default();
            for (k, (o, val)) in recs.iter().enumerate() {
                if u64::try_from(k).unwrap() != *o || src.get(o) != Some(val) {
                    stream_off.push(format!(
                        "p{p} offset {o}: {val} (source {:?}, at {k})",
                        src.get(o)
                    ));
                    break;
                }
            }
        }
        let held: BTreeSet<&String> = rs.values().flat_map(BTreeMap::values).collect();
        let missing = appended
            .iter()
            .filter(|(v, _, a)| a.is_some_and(|a| a < *m) && !held.contains(v))
            .count();
        let early = appended
            .iter()
            .filter(|(v, s, _)| *s > *m && held.contains(v))
            .count();
        println!(
            "moment {i} ({m}, {phase}): sum {sum}, accounts {n}, off {}, index {through}, stream {} records ({missing} missing, {early} after the moment, {} not at the source's offsets)",
            off.len(),
            held.len(),
            stream_off.len()
        );
        if (sum, n) != (ACCOUNTS * 1000, ACCOUNTS) {
            failures.push(format!(
                "moment {i} ({m}, {phase}): the table came back with sum {sum}, {n} accounts"
            ));
        }
        if !off.is_empty() {
            failures.push(format!(
                "moment {i} ({m}, {phase}): {} accounts differ from the stream at the moment: {:?}",
                off.len(),
                off.iter().take(6).collect::<Vec<_>>()
            ));
        }
        // The queue: every message published before the moment and not
        // taken by then is there; none published after it, or acknowledged
        // before it, is.
        let (st, v) = sql_as(
            &h,
            1,
            &ruser,
            "nbk_db",
            "CALL sprig.mq_browse('jobs', 1000, 'nbk_db')",
        )
        .await;
        // seq, body, ...
        let in_queue: BTreeSet<String> = if st == 200 {
            rows(&v).iter().map(|r| text(&r[1])).collect()
        } else {
            failures.push(format!(
                "moment {i} ({m}, {phase}): browsing the queue: {st} {v}"
            ));
            BTreeSet::new()
        };
        let q_missing = queued
            .iter()
            .filter(|q| {
                q.2.is_some_and(|a| a < *m)
                    && q.3.is_none_or(|t| t > *m)
                    && !in_queue.contains(&q.0)
            })
            .count();
        let q_extra = queued
            .iter()
            .filter(|q| (q.1 > *m || q.4.is_some_and(|d| d < *m)) && in_queue.contains(&q.0))
            .count();
        // A TRUNCATE or DROP at or before the moment: none of the old rows.
        for (t, at) in [("side_t", tr), ("side_d", dr)] {
            if *m > at.1 {
                let (st, v) = sql_as(
                    &h,
                    1,
                    &ruser,
                    "nbk_db",
                    &format!("SELECT COUNT(*) FROM {t}"),
                )
                .await;
                let left = if st == 200 { num(&rows(&v)[0][0]) } else { 0 };
                if left > 0 {
                    failures.push(format!(
                        "moment {i} ({m}, {phase}): {t} holds {left} rows after its TRUNCATE/DROP"
                    ));
                }
            } else if *m < at.0 {
                let v = sql_by(
                    &h,
                    1,
                    &ruser,
                    "nbk_db",
                    &format!("SELECT COUNT(*) FROM {t}"),
                )
                .await;
                if num(&rows(&v)[0][0]) != 50 {
                    failures.push(format!(
                        "moment {i} ({m}, {phase}): {t} lost rows before its TRUNCATE/DROP: {v}"
                    ));
                }
            }
        }
        println!(
            "moment {i} ({m}, {phase}): queue {} messages ({q_missing} missing, {q_extra} not due)",
            in_queue.len()
        );
        if q_missing > 0 || q_extra > 0 {
            failures.push(format!(
                "moment {i} ({m}, {phase}): queue messages missing {q_missing}, not due {q_extra}"
            ));
        }
        if missing > 0 || early > 0 || !stream_off.is_empty() {
            failures.push(format!(
                "moment {i} ({m}, {phase}): stream records missing {missing}, after the moment {early}, off the source's offsets {stream_off:?}"
            ));
        }
    }
    assert!(picked.len() >= 6, "too few moments: {picked:?}");
    assert!(failures.is_empty(), "online DDL moments: {failures:#?}");
}
