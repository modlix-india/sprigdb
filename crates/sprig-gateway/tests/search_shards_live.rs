//! SE1655 (N2 M15 step 7): a table with a `FULLTEXT` key splits, and
//! `MATCH ... AGAINST` on it answers as the same table kept whole. On
//! replicated gateways with placement on (3 by default; `SS_GW` gateways):
//!
//! - a `FULLTEXT` table (2,000 rows of words from a 24-word vocabulary and
//!   200 English sentences) splits three ways; `CREATE TABLE ... SHARDS=2`
//!   with a `FULLTEXT` key and the tenant's `placement.presplit` split such
//!   a table too; a split table gets a `FULLTEXT` key
//!   (`ALTER TABLE ... ADD FULLTEXT`, `CREATE FULLTEXT INDEX`);
//! - `VECTOR` keys and search indexes still keep a table whole (39471);
//! - through every gateway, 30 natural-language and boolean queries give
//!   the split table the same rows with the same scores (to the bit, as
//!   the server prints them) as the whole copy, for every row found and
//!   for `ORDER BY MATCH ... DESC LIMIT 10`, after the split, a re-split
//!   of one shard and a merge of two neighbours; `WITH QUERY EXPANSION` on
//!   the split table answers 39420.
//!
//! With `SPRIGDB_ENGINE_SHARD_LEADERS=spread` the shards are led on other
//! nodes than the tenant's unit (read there after a read barrier, or with
//! `SPRIGDB_TEST_FULLTEXT_REMOTE=led` through the remote call). With
//! `SS_MOVE=1` (4 gateways, `SPRIGDB_ENGINE_SHARD_PLACEMENT=own`, sessions
//! anywhere on, shard leaders spread: with home leaders a session on a node
//! that doesn't lead the tenant runs on its home) every shard of the split table moves off one of the
//! tenant's voters to the spare node at the end, so that voter holds no
//! copy of any shard and its sessions search them through the remote call.
//!
//! ```sh
//! export SPRIGDB_ENGINE_INSECURE_CLUSTER=true
//! SPRIG_LIVE_PLACEMENT=on tools/live/stack.sh up 3
//! tools/live/stack.sh tenant live
//! eval "$(tools/live/stack.sh env live | sed 's/^/export /')"
//! cargo test -p sprig-gateway --test search_shards_live -- --ignored --nocapture
//! ```
//!
//! Works in the database `ss_db` (dropped at the start).

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::too_many_lines,
    clippy::print_stdout,
    missing_docs
)]

use std::collections::{BTreeMap, BTreeSet};
use std::fmt::Write as _;
use std::sync::Arc;
use std::time::{Duration, Instant};

use mysql_async::prelude::Queryable;
use mysql_async::{Conn, OptsBuilder, SslOpts};
use serde_json::{Value, json};
use sprig_catalog::units;
use sprig_meta::{EtcdConfig, EtcdStore, MetaStore, Tier};
use tokio::io::{AsyncReadExt, AsyncWriteExt};

const DB: &str = "ss_db";
const ROWS: u64 = 300;

/// The gateways (`SS_GW`, default 3).
fn nodes() -> u64 {
    std::env::var("SS_GW")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(3)
}

fn var(k: &str) -> String {
    std::env::var(k).unwrap_or_else(|_| {
        panic!("{k} is not set (live: tools/live/stack.sh up 3 with placement on, and a tenant)")
    })
}

struct Env {
    global: Arc<dyn MetaStore>,
    tenant: String,
    user: String,
    password: String,
    /// Per gateway: its MariaDB and HTTP addresses.
    gw: BTreeMap<u64, (String, String)>,
}

async fn env() -> Env {
    let cfg = EtcdConfig::new(vec![var("SPRIG_LIVE_ETCD")]);
    let global: Arc<dyn MetaStore> =
        Arc::new(EtcdStore::connect(Tier::Global, &cfg).await.unwrap());
    let gw = (1..=nodes())
        .map(|n| {
            (
                n,
                (
                    var(&format!("SPRIG_LIVE_GW{n}_MARIADB")),
                    var(&format!("SPRIG_LIVE_GW{n}_HTTP")),
                ),
            )
        })
        .collect();
    Env {
        global,
        tenant: var("SPRIG_LIVE_TENANT"),
        user: var("SPRIG_LIVE_USER"),
        password: var("SPRIG_LIVE_PASSWORD"),
        gw,
    }
}

impl Env {
    async fn tenant_id(&self) -> u64 {
        let prefix = self.global.tier().key("tenants/").unwrap();
        let page = self
            .global
            .list(
                &prefix,
                sprig_meta::ListOpts {
                    limit: 10_000,
                    ..sprig_meta::ListOpts::default()
                },
            )
            .await
            .unwrap();
        for kv in page.kvs {
            if let Ok(r) =
                sprig_meta::Record::<sprig_gateway::inherited::DirEntry>::decode(&kv.value)
                && r.body.name == self.tenant
            {
                return r.body.tenant_id;
            }
        }
        panic!("no tenant {} in the directory", self.tenant);
    }

    fn opts(&self, n: u64, db: Option<&str>) -> OptsBuilder {
        let (host, port) = self.gw[&n].0.rsplit_once(':').unwrap();
        OptsBuilder::default()
            .ip_or_hostname(host)
            .tcp_port(port.parse().unwrap())
            .user(Some(&self.user))
            .pass(Some(&self.password))
            .db_name(db)
            .ssl_opts(Some(
                SslOpts::default().with_danger_accept_invalid_certs(true),
            ))
    }

    async fn conn(&self, n: u64, db: Option<&str>) -> Conn {
        Conn::new(self.opts(n, db)).await.unwrap()
    }

    /// One number read through gateway `n`, retried for up to 60 s.
    async fn number(&self, n: u64, sql: &str) -> u64 {
        let t0 = Instant::now();
        loop {
            let r = match Conn::new(self.opts(n, Some(DB))).await {
                Ok(mut c) => c.query_first::<u64, _>(sql).await,
                Err(e) => Err(e),
            };
            match r {
                Ok(Some(x)) => return x,
                Ok(None) => panic!("no row for {sql}"),
                Err(e) => {
                    assert!(
                        t0.elapsed() < Duration::from_secs(60),
                        "gateway {n}: {sql}: {e}"
                    );
                    tokio::time::sleep(Duration::from_millis(300)).await;
                }
            }
        }
    }

    /// `POST /admin/v1/engine/shards:<action>` on the node that takes it:
    /// 409 (another node leads, a job is busy) is tried on the next node
    /// for 60 s; any other answer is returned.
    async fn shards(&self, action: &str, body: &Value) -> (u16, Value) {
        let t0 = Instant::now();
        let mut n = 1;
        loop {
            let (st, v) = http(
                "POST",
                &self.gw[&n].1,
                &format!("/admin/v1/engine/shards:{action}"),
                Some(body),
            )
            .await;
            if st != 409 {
                return (st, v);
            }
            assert!(
                t0.elapsed() < Duration::from_secs(60),
                "shards:{action} {body}: {st} {v}"
            );
            n = n % nodes() + 1;
            tokio::time::sleep(Duration::from_millis(300)).await;
        }
    }

    /// `shards:list` from the node that answers with the most (the tenant's
    /// leader).
    async fn list(&self, tenant: u64) -> Value {
        let mut best = Value::Null;
        let size = |v: &Value| {
            v["jobs"].as_array().map_or(0, Vec::len) + v["objects"].as_array().map_or(0, Vec::len)
        };
        for n in 1..=nodes() {
            let (st, v) = http(
                "POST",
                &self.gw[&n].1,
                "/admin/v1/engine/shards:list",
                Some(&json!({"tenant": tenant})),
            )
            .await;
            if st == 200 && size(&v) >= size(&best) {
                best = v;
            }
        }
        best
    }

    /// The tenant's objects the split route sees (with data in shard 0 or
    /// a map).
    async fn objects(&self, tenant: u64) -> BTreeSet<u64> {
        self.list(tenant).await["objects"]
            .as_array()
            .cloned()
            .unwrap_or_default()
            .iter()
            .filter_map(|o| o["object"].as_u64())
            .collect()
    }

    /// The tenant's split job ids.
    async fn jobs(&self, tenant: u64) -> BTreeSet<u64> {
        self.list(tenant).await["jobs"]
            .as_array()
            .cloned()
            .unwrap_or_default()
            .iter()
            .filter_map(|j| j["job"].as_u64())
            .collect()
    }

    /// Waits until every entry of job `job` is retired (60 s).
    async fn retired(&self, tenant: u64, job: u64) {
        let t0 = Instant::now();
        loop {
            let v = self.list(tenant).await;
            let mine: Vec<&Value> = v["jobs"]
                .as_array()
                .map(|a| {
                    a.iter()
                        .filter(|j| j["job"].as_u64() == Some(job))
                        .collect()
                })
                .unwrap_or_default();
            if !mine.is_empty() && mine.iter().all(|j| j["phase"] == "retired") {
                return;
            }
            assert!(
                t0.elapsed() < Duration::from_secs(60),
                "job {job} didn't cut over: {mine:?}"
            );
            tokio::time::sleep(Duration::from_millis(250)).await;
        }
    }

    /// `PUT /admin/v1/settings/<key>` for the tenant, retried on 503.
    async fn set_tenant(&self, key: &str, value: u64) {
        let body = json!({"scope": format!("tenant:{}", self.tenant), "value_text": value.to_string(), "reason": "search_shards_live"});
        let t0 = Instant::now();
        loop {
            let (st, v) = http(
                "PUT",
                &self.gw[&1].1,
                &format!("/admin/v1/settings/{key}"),
                Some(&body),
            )
            .await;
            if (200..300).contains(&st) {
                return;
            }
            assert!(
                st == 503 && t0.elapsed() < Duration::from_secs(30),
                "set {key}: {st} {v}"
            );
            tokio::time::sleep(Duration::from_millis(500)).await;
        }
    }
}

async fn http(method: &str, addr: &str, path: &str, body: Option<&Value>) -> (u16, Value) {
    let b = body.map(Value::to_string).unwrap_or_default();
    let mut s = tokio::net::TcpStream::connect(addr).await.unwrap();
    let req = format!(
        "{method} {path} HTTP/1.0\r\nHost: {addr}\r\nContent-Type: application/json\r\n\
         Content-Length: {}\r\n\r\n{b}",
        b.len()
    );
    s.write_all(req.as_bytes()).await.unwrap();
    let mut out = Vec::new();
    s.read_to_end(&mut out).await.unwrap();
    let text = String::from_utf8_lossy(&out);
    let status = text
        .split_whitespace()
        .nth(1)
        .and_then(|c| c.parse().ok())
        .unwrap_or(0);
    let body = text.split_once("\r\n\r\n").map_or("", |(_, b)| b);
    (status, serde_json::from_str(body).unwrap_or(Value::Null))
}

/// Rows `id, body` (and `v` when `vector`) into `t`: every third body says
/// "alpha".
async fn fill(c: &mut Conn, t: &str, vector: bool) {
    let mut q = if vector {
        format!("INSERT INTO {t} (id, body, v) VALUES ")
    } else {
        format!("INSERT INTO {t} (id, body) VALUES ")
    };
    for id in 0..ROWS {
        if id > 0 {
            q.push(',');
        }
        let word = if id % 3 == 0 { "alpha" } else { "beta" };
        if vector {
            let _ = write!(q, "({id},'{word} row {id}',VEC_FromText('[{id},1,2]'))");
        } else {
            let _ = write!(q, "({id},'{word} row {id}')");
        }
    }
    c.query_drop(q).await.unwrap();
}

/// Creates and fills a table; returns its object id (the object the split
/// route lists that wasn't there before).
async fn table(env: &Env, c: &mut Conn, tenant: u64, ddl: &str, t: &str, vector: bool) -> u64 {
    let before = env.objects(tenant).await;
    c.query_drop(ddl).await.unwrap();
    fill(c, t, vector).await;
    let t0 = Instant::now();
    loop {
        let after = env.objects(tenant).await;
        let new: Vec<u64> = after.difference(&before).copied().collect();
        if new.len() == 1 {
            return new[0];
        }
        assert!(
            t0.elapsed() < Duration::from_secs(30),
            "{t}: new objects {new:?}"
        );
        tokio::time::sleep(Duration::from_millis(300)).await;
    }
}

/// `sql` fails, saying the refusal's words; prints the error.
async fn refused(c: &mut Conn, sql: &str, says: &str) {
    let e = c
        .query_drop(sql)
        .await
        .expect_err(&format!("refused: {sql}"));
    let m = e.to_string();
    assert!(m.contains(says), "{sql}: {m}");
    println!("ss: refused as it should be: {sql}\n    -> {m}");
}

const VOCAB: [&str; 24] = [
    "amber", "basil", "cedar", "delta", "ember", "fjord", "grove", "harbor", "indigo", "jasper",
    "kelp", "lumen", "maple", "nectar", "onyx", "pebble", "quartz", "raven", "sable", "thistle",
    "umber", "velvet", "willow", "yarrow",
];

const SENTENCES: [&str; 20] = [
    "The river runs past the old mill in the morning light",
    "A garden of roses grows beside the stone wall",
    "Running water turns the wheel of the mill",
    "Morning light falls on the quiet harbor town",
    "The old library keeps maps of every river in the land",
    "Children play in the garden until the evening bell",
    "A storm over the harbor kept the boats at home",
    "Fresh bread from the bakery smells of the morning",
    "The mill was rebuilt after the great flood",
    "Light rain fell on the garden all night",
    "The harbor master counts the boats each evening",
    "Old maps show a road along the river to the sea",
    "Water from the mountain spring is cold and clear",
    "The bakery opens before the morning light",
    "Roses and thistles grow wild along the stone road",
    "The library reading room is quiet in the evening",
    "A bridge of stone crosses the river near the mill",
    "Boats leave the harbor with the morning tide",
    "The flood reached the garden wall but not the house",
    "Evening bells ring over the quiet water",
];

/// 30 queries: `true` for `IN BOOLEAN MODE`.
const QUERIES: [(bool, &str); 30] = [
    (false, "amber"),
    (false, "basil cedar"),
    (false, "delta ember fjord"),
    (false, "harbor"),
    (false, "quartz raven"),
    (false, "the river"),
    (false, "morning light"),
    (false, "willow yarrow umber"),
    (false, "kelp"),
    (false, "maple nectar onyx pebble"),
    (false, "sable"),
    (false, "velvet thistle"),
    (false, "running water"),
    (false, "garden roses"),
    (false, "indigo jasper lumen"),
    (true, "+amber -basil"),
    (true, "+cedar +delta"),
    (true, "amb*"),
    (true, "\"quartz raven\""),
    (true, "+(maple nectar) -onyx"),
    (true, "~sable velvet"),
    (true, ">willow <yarrow"),
    (true, "+harbor ~indigo"),
    (true, "lum*"),
    (true, "\"the river\""),
    (true, "+light -morning"),
    (true, "+(kelp grove) +umber"),
    (true, "-fjord +ember"),
    (true, "jasper (onyx pebble)"),
    (true, "+river* water"),
];

/// The corpus: 2,000 rows of words, 200 sentences; the same every run.
fn corpus() -> Vec<(u64, String, String)> {
    let mut x: u64 = 0x2545_f491_4f6c_dd1d;
    let mut next = |n: usize| {
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        usize::try_from(x % n as u64).unwrap()
    };
    let mut out = Vec::new();
    for i in 0..2000u64 {
        let nt = 1 + next(3);
        let title: Vec<&str> = (0..nt).map(|_| VOCAB[next(VOCAB.len())]).collect();
        let nb = 3 + next(10);
        let body: Vec<&str> = (0..nb).map(|_| VOCAB[next(VOCAB.len())]).collect();
        out.push((i + 1, title.join(" "), body.join(" ")));
    }
    for i in 0..200u64 {
        let s = SENTENCES[usize::try_from(i).unwrap() % SENTENCES.len()];
        let w = VOCAB[next(VOCAB.len())];
        out.push((10_001 + i, format!("note {}", i % 7), format!("{s} {w}")));
    }
    out
}

const FT_TABLE: &str =
    "(id BIGINT PRIMARY KEY, title VARCHAR(200), body TEXT, FULLTEXT KEY ft (title, body))";

/// Inserts `rows` into `t`, 200 to a statement.
async fn insert(c: &mut Conn, t: &str, rows: &[(u64, String, String)]) {
    for chunk in rows.chunks(200) {
        let mut q = format!("INSERT INTO {t} (id, title, body) VALUES ");
        for (i, (id, a, b)) in chunk.iter().enumerate() {
            if i > 0 {
                q.push(',');
            }
            let _ = write!(q, "({id},'{a}','{b}')");
        }
        // With shard leaders spread a statement over several shards may be
        // asked to retry while their leadership gathers (39110, nothing
        // written).
        let t0 = Instant::now();
        while let Err(e) = c.query_drop(q.as_str()).await {
            let m = e.to_string();
            assert!(
                t0.elapsed() < Duration::from_secs(60)
                    && (m.contains("39110") || m.contains("39470") || m.contains("1213")),
                "insert into {t}: {m}"
            );
            println!("ss: insert into {t}: retrying after {m}");
            tokio::time::sleep(Duration::from_millis(300)).await;
        }
    }
}

fn against(boolean: bool, q: &str) -> String {
    let q = q.replace('\'', "''");
    if boolean {
        format!("MATCH(title, body) AGAINST ('{q}' IN BOOLEAN MODE)")
    } else {
        format!("MATCH(title, body) AGAINST ('{q}')")
    }
}

/// `(id, score as the server prints it)` rows of `sql` through `c`, retried
/// on a retryable error for 60 s (a shard moving, a leader changing).
async fn rows(c: &mut Conn, sql: &str, what: &str) -> Vec<(u64, String)> {
    let t0 = Instant::now();
    loop {
        match c.query::<(u64, String), _>(sql).await {
            Ok(v) => return v,
            Err(e) => {
                let m = e.to_string();
                println!("ss: {what}: retrying after {m}");
                assert!(
                    t0.elapsed() < Duration::from_secs(60)
                        && (m.contains("39110") || m.contains("39470") || m.contains("1213")),
                    "{what}: {sql}: {m}"
                );
                tokio::time::sleep(Duration::from_millis(300)).await;
            }
        }
    }
}

/// Rows by score.
fn groups(v: &[(u64, String)]) -> BTreeMap<String, BTreeSet<u64>> {
    let mut g: BTreeMap<String, BTreeSet<u64>> = BTreeMap::new();
    for (id, s) in v {
        g.entry(s.clone()).or_default().insert(*id);
    }
    g
}

/// Through every gateway, every query on `split` answers as on `whole`:
/// every row with its score, and the page of the best 10 (rows tied at its
/// last score may be others of that score). Returns the rows found.
async fn compare(env: &Env, whole: &str, split: &str, stage: &str) -> usize {
    let mut found = 0;
    let t_stage = Instant::now();
    // Time spent on each gateway's queries of the whole table and of the
    // split one (ms), for the stage's line.
    let mut took = Vec::new();
    for n in 1..=nodes() {
        let mut c = env.conn(n, Some(DB)).await;
        let (mut tw, mut ts) = (Duration::ZERO, Duration::ZERO);
        for (boolean, q) in QUERIES {
            let m = against(boolean, q);
            let all = |t: &str| format!("SELECT id, CAST({m} AS CHAR) FROM {t} WHERE {m}");
            let t0 = Instant::now();
            let w = rows(&mut c, &all(whole), stage).await;
            tw += t0.elapsed();
            let t0 = Instant::now();
            let s = rows(&mut c, &all(split), stage).await;
            ts += t0.elapsed();
            assert_eq!(
                groups(&w),
                groups(&s),
                "{stage}: gw{n} {q:?}: the rows or scores differ"
            );
            found += s.len();
            let page = |t: &str| {
                format!(
                    "SELECT id, CAST({m} AS CHAR) FROM {t} WHERE {m} ORDER BY {m} DESC LIMIT 10"
                )
            };
            let t0 = Instant::now();
            let w = rows(&mut c, &page(whole), stage).await;
            tw += t0.elapsed();
            let t0 = Instant::now();
            let s = rows(&mut c, &page(split), stage).await;
            ts += t0.elapsed();
            let ws: Vec<&String> = w.iter().map(|x| &x.1).collect();
            let ss: Vec<&String> = s.iter().map(|x| &x.1).collect();
            assert_eq!(ws, ss, "{stage}: gw{n} {q:?}: the page's scores differ");
            let (mut wg, mut sg) = (groups(&w), groups(&s));
            if let Some(last) = w.last() {
                wg.remove(&last.1);
                sg.remove(&last.1);
            }
            assert_eq!(wg, sg, "{stage}: gw{n} {q:?}: the page's rows differ");
        }
        if split != whole {
            let e = c
                .query_drop(format!(
                    "SELECT id FROM {split} WHERE MATCH(title, body) AGAINST ('amber' WITH QUERY \
                     EXPANSION)"
                ))
                .await
                .expect_err("query expansion on a split table");
            assert!(e.to_string().contains("39420"), "{stage}: gw{n}: {e}");
        }
        drop(c);
        took.push((tw.as_millis(), ts.as_millis()));
    }
    println!(
        "ss: {stage}: {} queries x {} gateways answer alike ({found} rows) in {:?}; ms per \
         gateway (whole, split): {took:?}",
        QUERIES.len(),
        nodes(),
        t_stage.elapsed()
    );
    found
}

/// `sprig_fulltext_remote_shard_searches_total` of gateway `n` (its
/// metrics listener, `SPRIG_LIVE_PORT` + 90 + n).
#[allow(clippy::cast_possible_truncation, clippy::cast_sign_loss)]
async fn remote_searches(n: u64) -> u64 {
    let base: u64 = std::env::var("SPRIG_LIVE_PORT")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(45_000);
    let addr = format!("127.0.0.1:{}", base + 90 + n);
    let Ok(mut s) = tokio::net::TcpStream::connect(&addr).await else {
        return 0;
    };
    let req = format!("GET /metrics HTTP/1.0\r\nHost: {addr}\r\n\r\n");
    s.write_all(req.as_bytes()).await.unwrap();
    let mut out = Vec::new();
    let _ = s.read_to_end(&mut out).await;
    String::from_utf8_lossy(&out)
        .lines()
        .filter(|l| l.starts_with("sprig_fulltext_remote_shard_searches_total"))
        .filter_map(|l| l.rsplit(' ').next()?.parse::<f64>().ok())
        .map(|v| v as u64)
        .sum()
}

/// Every gateway's remote shard searches so far.
async fn remote_all() -> Vec<u64> {
    let mut v = Vec::new();
    for n in 1..=nodes() {
        v.push(remote_searches(n).await);
    }
    v
}

/// The shards of `object` (`shards:list`'s map).
async fn shards_of(env: &Env, tenant: u64, object: u64) -> Vec<u32> {
    env.list(tenant).await["objects"]
        .as_array()
        .cloned()
        .unwrap_or_default()
        .into_iter()
        .find(|o| o["object"].as_u64() == Some(object))
        .map(|o| {
            o["map"]
                .as_array()
                .cloned()
                .unwrap_or_default()
                .iter()
                .filter_map(|r| r["shard"].as_u64())
                .map(|s| u32::try_from(s).unwrap())
                .collect()
        })
        .unwrap_or_default()
}

/// A split job that `shards:<action>` started, waited for.
async fn run_job(env: &Env, tenant: u64, action: &str, body: &Value) {
    let (st, v) = env.shards(action, body).await;
    assert_eq!(st, 200, "shards:{action} {body}: {v}");
    env.retired(tenant, v["job"].as_u64().unwrap()).await;
}

/// Moves every shard of `shards` off one of the tenant's voters (not its
/// home) to a node holding no copy of the tenant (`SS_MOVE=1`, 4 gateways).
async fn move_off(tenant: u64, shards: &[u32]) -> u64 {
    let cfg = EtcdConfig::new(vec![var("SPRIG_LIVE_ETCD")]);
    let dc_id = sprig_common::ids::DcId::new(
        std::env::var("SPRIG_LIVE_DC").unwrap_or_else(|_| "dc-a".into()),
    )
    .unwrap();
    let dc: Arc<dyn MetaStore> = Arc::new(EtcdStore::connect(Tier::Dc(dc_id), &cfg).await.unwrap());
    let d = units::read(dc.as_ref(), tenant).await.unwrap().unwrap();
    let spare: Vec<u64> = (1..=nodes()).filter(|n| !d.voters.contains(n)).collect();
    assert!(!spare.is_empty(), "every node holds the tenant: {d:?}");
    let from = *d.voters.iter().find(|v| **v != d.home).unwrap();
    let to = spare[0];
    println!("ss: moving shards {shards:?} off node {from} to node {to}");
    for &sh in shards {
        let u = sprig_engine::shards::shard_unit(tenant, sh).unwrap().0;
        let t0 = Instant::now();
        loop {
            match units::start_move_unit(dc.as_ref(), tenant, u, from, to, "test: SE1655").await {
                Ok(_) => break,
                Err(e) => {
                    assert!(
                        t0.elapsed() < Duration::from_secs(60),
                        "move of unit {u}: {e}"
                    );
                    tokio::time::sleep(Duration::from_millis(500)).await;
                }
            }
        }
    }
    let t0 = Instant::now();
    for &sh in shards {
        let u = sprig_engine::shards::shard_unit(tenant, sh).unwrap().0;
        loop {
            let d = units::read_unit(dc.as_ref(), tenant, u)
                .await
                .unwrap()
                .unwrap();
            if d.moving.is_none() && d.voters.contains(&to) && !d.voters.contains(&from) {
                break;
            }
            assert!(
                t0.elapsed() < Duration::from_secs(180),
                "unit {u} didn't move: {d:?}"
            );
            tokio::time::sleep(Duration::from_millis(500)).await;
        }
    }
    println!("ss: moved in {:?}", t0.elapsed());
    // The old replicas go with the stale-replica sweep.
    tokio::time::sleep(Duration::from_secs(10)).await;
    // What node `from` still holds of the moved units (its own Raft view).
    let (st, rep) = http(
        "GET",
        &var(&format!("SPRIG_LIVE_GW{from}_HTTP")),
        "/admin/v1/engine/units",
        None,
    )
    .await;
    println!(
        "ss: node {from}'s units report: {st}, {} units",
        rep["units"].as_array().map_or(0, Vec::len)
    );
    let moved: Vec<u64> = shards
        .iter()
        .map(|&sh| sprig_engine::shards::shard_unit(tenant, sh).unwrap().0)
        .collect();
    for u in rep["units"].as_array().cloned().unwrap_or_default() {
        if u["unit"].as_u64().is_some_and(|x| moved.contains(&x)) {
            println!(
                "ss: node {from} still holds unit {}: voters {} learners {} leader {} applied {}",
                u["unit"], u["voters"], u["learners"], u["leader"], u["applied"]
            );
        }
    }
    from
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "live: tools/live/stack.sh up 3 with placement on, and a tenant"]
async fn ss_1_fulltext_tables_split_and_answer_as_whole_tables() {
    let env = env().await;
    let tenant = env.tenant_id().await;
    println!(
        "ss: {} gateways; shard leaders {:?}, placement {:?}, remote {:?}",
        nodes(),
        std::env::var("SPRIGDB_ENGINE_SHARD_LEADERS").ok(),
        std::env::var("SPRIGDB_ENGINE_SHARD_PLACEMENT").ok(),
        std::env::var("SPRIGDB_TEST_FULLTEXT_REMOTE").ok()
    );
    env.set_tenant("placement.presplit", 0).await;
    let mut c = env.conn(1, None).await;
    c.query_drop(format!("DROP DATABASE IF EXISTS {DB}"))
        .await
        .unwrap();
    c.query_drop(format!("CREATE DATABASE {DB}")).await.unwrap();
    c.query_drop(format!("USE {DB}")).await.unwrap();

    // 1. A FULLTEXT table splits; VECTOR keys and search indexes still keep
    //    a table whole.
    let rows = corpus();
    c.query_drop(format!("CREATE TABLE fw {FT_TABLE}"))
        .await
        .unwrap();
    insert(&mut c, "fw", &rows).await;
    let before = env.objects(tenant).await;
    c.query_drop(format!("CREATE TABLE fs {FT_TABLE}"))
        .await
        .unwrap();
    insert(&mut c, "fs", &rows[..2000]).await;
    let t0 = Instant::now();
    let fs = loop {
        let new: Vec<u64> = env
            .objects(tenant)
            .await
            .difference(&before)
            .copied()
            .collect();
        if new.len() == 1 {
            break new[0];
        }
        assert!(t0.elapsed() < Duration::from_secs(30), "fs: {new:?}");
        tokio::time::sleep(Duration::from_millis(300)).await;
    };
    // The whole table's index on every gateway first (a node that served
    // it whole builds its shards' indexes as they are born).
    compare(&env, "fw", "fw", "whole").await;
    let t0 = Instant::now();
    run_job(
        &env,
        tenant,
        "split",
        &json!({"tenant": tenant, "object": fs, "ways": 3}),
    )
    .await;
    println!(
        "ss: fs (object {fs}) split three ways in {:?}: shards {:?}",
        t0.elapsed(),
        shards_of(&env, tenant, fs).await
    );
    // Rows written after the split land in the shards.
    insert(&mut c, "fs", &rows[2000..]).await;
    compare(&env, "fw", "fs", "split").await;
    let calls = remote_all().await;
    println!("ss: remote shard searches per gateway after the split: {calls:?}");
    if std::env::var("SPRIGDB_TEST_FULLTEXT_REMOTE").is_ok_and(|v| v == "led") {
        assert!(
            calls.iter().sum::<u64>() > 0,
            "the remote path ran: {calls:?}"
        );
    }

    let vt = table(
        &env,
        &mut c,
        tenant,
        "CREATE TABLE vt (id BIGINT PRIMARY KEY, body TEXT NOT NULL, v VECTOR(3) NOT NULL, \
         VECTOR INDEX (v))",
        "vt",
        true,
    )
    .await;
    let (st, v) = env
        .shards("split", &json!({"tenant": tenant, "object": vt, "ways": 2}))
        .await;
    let m = v.to_string();
    assert!(
        st == 400 && m.contains("has a VECTOR index") && m.contains("index files"),
        "split of {vt}: {st} {m}"
    );
    let pl = table(
        &env,
        &mut c,
        tenant,
        "CREATE TABLE pl (id BIGINT PRIMARY KEY, body TEXT NOT NULL)",
        "pl",
        false,
    )
    .await;
    let pv = table(
        &env,
        &mut c,
        tenant,
        "CREATE TABLE pv (id BIGINT PRIMARY KEY, body TEXT NOT NULL, v VECTOR(3) NOT NULL)",
        "pv",
        true,
    )
    .await;
    for object in [pl, pv] {
        run_job(
            &env,
            tenant,
            "split",
            &json!({"tenant": tenant, "object": object, "ways": 2}),
        )
        .await;
    }
    // 2. A split table gets a FULLTEXT key, no vector key or search index.
    c.query_drop("ALTER TABLE pl ADD FULLTEXT KEY fx (body)")
        .await
        .unwrap();
    let want = ROWS.div_ceil(3);
    for n in 1..=nodes() {
        let sql = "SELECT COUNT(*) FROM pl WHERE MATCH(body) AGAINST ('alpha')";
        assert_eq!(env.number(n, sql).await, want, "pl through gateway {n}");
    }
    c.query_drop("DROP INDEX fx ON pl").await.unwrap();
    c.query_drop("CREATE FULLTEXT INDEX fx2 ON pl (body)")
        .await
        .unwrap();
    refused(
        &mut c,
        "ALTER TABLE pv ADD VECTOR INDEX (v)",
        "is split into shard units",
    )
    .await;
    refused(
        &mut c,
        "CREATE SEARCH INDEX pl_ix ON pl (body TEXT)",
        "is split into shard units",
    )
    .await;

    // 3. SHARDS=2 and presplit split a FULLTEXT table.
    let jobs0 = env.jobs(tenant).await;
    c.query_drop(format!("CREATE TABLE fh {FT_TABLE} SHARDS=2"))
        .await
        .unwrap();
    let jobs1 = env.jobs(tenant).await;
    assert_eq!(
        jobs1.difference(&jobs0).count(),
        1,
        "SHARDS=2: {jobs0:?} -> {jobs1:?}"
    );
    env.set_tenant("placement.presplit", 2).await;
    tokio::time::sleep(Duration::from_secs(3)).await;
    c.query_drop(format!("CREATE TABLE fp {FT_TABLE}"))
        .await
        .unwrap();
    let jobs2 = env.jobs(tenant).await;
    assert_eq!(
        jobs2.difference(&jobs1).count(),
        1,
        "presplit: {jobs1:?} -> {jobs2:?}"
    );
    env.set_tenant("placement.presplit", 0).await;
    for t in ["fh", "fp"] {
        insert(&mut c, t, &rows).await;
    }
    compare(&env, "fw", "fh", "SHARDS=2").await;
    compare(&env, "fw", "fp", "presplit").await;

    // 4. A re-split of one shard, then a merge of two neighbours.
    let s = shards_of(&env, tenant, fs).await;
    run_job(
        &env,
        tenant,
        "split",
        &json!({"tenant": tenant, "shard": s[0], "ways": 2}),
    )
    .await;
    let s = shards_of(&env, tenant, fs).await;
    println!("ss: re-split: shards {s:?}");
    compare(&env, "fw", "fs", "re-split").await;
    run_job(
        &env,
        tenant,
        "merge",
        &json!({"tenant": tenant, "shards": [s[1], s[2]]}),
    )
    .await;
    let s = shards_of(&env, tenant, fs).await;
    println!("ss: merge: shards {s:?}");
    compare(&env, "fw", "fs", "merge").await;

    // 5. Every shard of fs off one of the tenant's voters (SS_MOVE=1):
    //    that node searches them through the remote call.
    if std::env::var("SS_MOVE").is_ok_and(|v| v == "1") {
        let from = move_off(tenant, &s).await;
        let before = remote_searches(from).await;
        compare(&env, "fw", "fs", "moved").await;
        let after = remote_searches(from).await;
        println!(
            "ss: node {from} (no copy of any shard) searched remotely {} times; all: {:?}",
            after - before,
            remote_all().await
        );
        assert!(after > before, "node {from} searched its shards remotely");
    }
    println!("ss: done");
}

// ---------------------------------------------------------------------------
// SE2256: how long `MATCH` takes on a split table and on a gateway that
// follows the tenant's unit, against the home's whole table.

const BENCH_DB: &str = "ss_bench";

/// The sum of every series of `name` on gateway `n`'s metrics listener.
#[allow(clippy::cast_possible_truncation, clippy::cast_sign_loss)]
async fn metric(n: u64, name: &str) -> u64 {
    let base: u64 = std::env::var("SPRIG_LIVE_PORT")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(45_000);
    let addr = format!("127.0.0.1:{}", base + 90 + n);
    let Ok(mut s) = tokio::net::TcpStream::connect(&addr).await else {
        return 0;
    };
    let req = format!("GET /metrics HTTP/1.0\r\nHost: {addr}\r\n\r\n");
    s.write_all(req.as_bytes()).await.unwrap();
    let mut out = Vec::new();
    let _ = s.read_to_end(&mut out).await;
    String::from_utf8_lossy(&out)
        .lines()
        .filter(|l| {
            l.strip_prefix(name)
                .is_some_and(|r| r.starts_with(' ') || r.starts_with('{'))
        })
        .filter_map(|l| l.rsplit(' ').next()?.parse::<f64>().ok())
        .map(|v| v as u64)
        .sum()
}

/// The counters each run's statements are measured by.
const BENCH_METRICS: [&str; 3] = [
    "sprig_unit_peer_reads_total",
    "sprig_unit_follower_reads_total",
    "sprig_fulltext_remote_shard_searches_total",
];

async fn bench_metrics() -> Vec<Vec<u64>> {
    let mut v = Vec::new();
    for n in 1..=nodes() {
        v.push(metric_vec(n).await);
    }
    v
}

/// One run: the 30 queries in both forms (every row with its score; the
/// best 10) on `t`. Returns the rows found.
async fn bench_run(c: &mut Conn, t: &str) -> usize {
    let mut found = 0;
    for (boolean, q) in QUERIES {
        let m = against(boolean, q);
        found += rows(
            c,
            &format!("SELECT id, CAST({m} AS CHAR) FROM {t} WHERE {m}"),
            "bench",
        )
        .await
        .len();
        found += rows(
            c,
            &format!("SELECT id, CAST({m} AS CHAR) FROM {t} WHERE {m} ORDER BY {m} DESC LIMIT 10"),
            "bench",
        )
        .await
        .len();
    }
    found
}

/// `threads` runs at once on `t`, one per connection of `conns`; the wall
/// time in ms and the rows found.
async fn bench_timed(conns: &mut Vec<Conn>, t: &str) -> (f64, usize) {
    let t0 = Instant::now();
    let mut tasks = Vec::new();
    for mut c in conns.drain(..) {
        let t = t.to_owned();
        tasks.push(tokio::spawn(async move {
            let f = bench_run(&mut c, &t).await;
            (c, f)
        }));
    }
    let mut found = 0;
    for task in tasks {
        let (c, f) = task.await.unwrap();
        conns.push(c);
        found += f;
    }
    (t0.elapsed().as_secs_f64() * 1000.0, found)
}

fn median(v: &[f64]) -> f64 {
    let mut s = v.to_vec();
    s.sort_by(f64::total_cmp);
    let n = s.len();
    if n == 0 {
        return f64::NAN;
    }
    if n % 2 == 1 {
        s[n / 2]
    } else {
        f64::midpoint(s[n / 2 - 1], s[n / 2])
    }
}

fn spread(v: &[f64]) -> String {
    let lo = v.iter().copied().fold(f64::INFINITY, f64::min);
    let hi = v.iter().copied().fold(f64::NEG_INFINITY, f64::max);
    format!(
        "median {:.3} min {lo:.3} max {hi:.3} n {}",
        median(v),
        v.len()
    )
}

/// SE2256's measure: `fw` and `fw2` hold the corpus whole, `fs` split three
/// ways (with `SS_MOVE=1`, every shard moved off one tenant voter). In each
/// of `SS_ROUNDS` rounds (default 12) every gateway runs the 60 statements
/// on the three tables, in an order rotated per round, with `SS_THREADS`
/// connections at once (a comma list; default 1). Prints each cell's time
/// over the home's `fw` (`cell`), `fw2` over `fw` on each gateway (the
/// control), and unit peer reads, follower reads and remote shard searches
/// per statement.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
#[ignore = "live: tools/live/stack.sh up 3 with placement on, and a tenant"]
#[allow(clippy::cast_precision_loss)]
async fn ss_2_match_latency() {
    let env = env().await;
    let tenant = env.tenant_id().await;
    let rounds: usize = std::env::var("SS_ROUNDS")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(12);
    let threads: Vec<usize> = std::env::var("SS_THREADS")
        .unwrap_or_else(|_| "1".into())
        .split(',')
        .filter_map(|x| x.trim().parse().ok())
        .collect();
    println!(
        "ssb: {} gateways; shard leaders {:?}, placement {:?}, sessions anywhere {:?}; rounds {rounds}, threads {threads:?}",
        nodes(),
        std::env::var("SPRIGDB_ENGINE_SHARD_LEADERS").ok(),
        std::env::var("SPRIGDB_ENGINE_SHARD_PLACEMENT").ok(),
        std::env::var("SPRIGDB_ENGINE_SESSIONS_ANYWHERE").ok(),
    );
    env.set_tenant("placement.presplit", 0).await;
    let mut c = env.conn(1, None).await;
    c.query_drop(format!("DROP DATABASE IF EXISTS {BENCH_DB}"))
        .await
        .unwrap();
    c.query_drop(format!("CREATE DATABASE {BENCH_DB}"))
        .await
        .unwrap();
    c.query_drop(format!("USE {BENCH_DB}")).await.unwrap();
    let rows_all = corpus();
    for t in ["fw", "fw2"] {
        c.query_drop(format!("CREATE TABLE {t} {FT_TABLE}"))
            .await
            .unwrap();
        insert(&mut c, t, &rows_all).await;
    }
    let before = env.objects(tenant).await;
    c.query_drop(format!("CREATE TABLE fs {FT_TABLE}"))
        .await
        .unwrap();
    insert(&mut c, "fs", &rows_all[..2000]).await;
    let t0 = Instant::now();
    let fs = loop {
        let new: Vec<u64> = env
            .objects(tenant)
            .await
            .difference(&before)
            .copied()
            .collect();
        if new.len() == 1 {
            break new[0];
        }
        assert!(t0.elapsed() < Duration::from_secs(30), "fs: {new:?}");
        tokio::time::sleep(Duration::from_millis(300)).await;
    };
    // Every gateway indexes fs whole first, so its shards' indexes are
    // made as they are born.
    for n in 1..=nodes() {
        let mut g = env.conn(n, Some(BENCH_DB)).await;
        bench_run(&mut g, "fs").await;
    }
    run_job(
        &env,
        tenant,
        "split",
        &json!({"tenant": tenant, "object": fs, "ways": 3}),
    )
    .await;
    insert(&mut c, "fs", &rows_all[2000..]).await;
    let shards = shards_of(&env, tenant, fs).await;
    println!("ssb: fs (object {fs}) split: shards {shards:?}");
    if std::env::var("SS_MOVE").is_ok_and(|v| v == "1") {
        let from = move_off(tenant, &shards).await;
        println!("ssb: node {from} holds no copy of any shard of fs");
    }
    drop(c);
    let tables = ["fw", "fs", "fw2"];
    for &th in &threads {
        let mut conns: BTreeMap<u64, Vec<Conn>> = BTreeMap::new();
        for n in 1..=nodes() {
            let mut v = Vec::new();
            for _ in 0..th {
                v.push(env.conn(n, Some(BENCH_DB)).await);
            }
            conns.insert(n, v);
        }
        // A warm-up round (indexes, plans, connections), not counted; the
        // rows found must be the same in every table.
        for n in 1..=nodes() {
            let mut found = Vec::new();
            for t in tables {
                found.push(bench_timed(conns.get_mut(&n).unwrap(), t).await.1);
            }
            assert!(
                found.iter().all(|f| *f == found[0]),
                "gw{n}: rows found differ: {found:?}"
            );
        }
        // ms per (gateway, table), per round.
        let mut ms: BTreeMap<(u64, &str), Vec<f64>> = BTreeMap::new();
        let m0 = bench_metrics().await;
        let mut per: BTreeMap<(u64, &str), Vec<u64>> = BTreeMap::new();
        for r in 0..rounds {
            let mut line = format!("ssb: t{th} round {r}:");
            for n in 1..=nodes() {
                for slot in 0..tables.len() {
                    let t = tables[(slot + r) % tables.len()];
                    let pre = metric_vec(n).await;
                    let (took, _) = bench_timed(conns.get_mut(&n).unwrap(), t).await;
                    let post = metric_vec(n).await;
                    let sum = per
                        .entry((n, t))
                        .or_insert_with(|| vec![0; BENCH_METRICS.len()]);
                    for (acc, (p1, p0)) in sum.iter_mut().zip(post.iter().zip(&pre)) {
                        *acc += p1.saturating_sub(*p0);
                    }
                    ms.entry((n, t)).or_default().push(took);
                    let _ = write!(line, " gw{n}/{t} {took:.0}");
                }
            }
            println!("{line}");
        }
        let m1 = bench_metrics().await;
        println!("ssb: t{th} metrics before {m0:?} after {m1:?} ({BENCH_METRICS:?})");
        let statements = (rounds * th * QUERIES.len() * 2) as f64;
        let home = ms[&(1, "fw")].clone();
        let mut worst = 0.0f64;
        for n in 1..=nodes() {
            for t in tables {
                let v = &ms[&(n, t)];
                let cell: Vec<f64> = v.iter().zip(&home).map(|(a, b)| a / b).collect();
                if t != "fw2" {
                    worst = worst.max(median(&cell));
                }
                let d = &per[&(n, t)];
                println!(
                    "ssb: t{th} gw{n} {t}: ms {}; cell (over gw1 fw) {}; per statement: peer reads {:.2}, follower reads {:.2}, remote searches {:.2}",
                    spread(v),
                    spread(&cell),
                    d[0] as f64 / statements,
                    d[1] as f64 / statements,
                    d[2] as f64 / statements,
                );
            }
            let ctl: Vec<f64> = ms[&(n, "fw2")]
                .iter()
                .zip(&ms[&(n, "fw")])
                .map(|(a, b)| a / b)
                .collect();
            let split: Vec<f64> = ms[&(n, "fs")]
                .iter()
                .zip(&ms[&(n, "fw")])
                .map(|(a, b)| a / b)
                .collect();
            println!(
                "ssb: t{th} gw{n} split/whole {}; control fw2/fw {}",
                spread(&split),
                spread(&ctl)
            );
        }
        println!("ssb: t{th} WORST cell median {worst:.3} (target <= 1.5)");
    }
    println!("ssb: done");
}

/// [`BENCH_METRICS`] of gateway `n`.
async fn metric_vec(n: u64) -> Vec<u64> {
    let mut g = Vec::new();
    for m in BENCH_METRICS {
        g.push(metric(n, m).await);
    }
    g
}
