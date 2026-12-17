//! SE2420: a unit's replica that leaves a node takes that node's full-text
//! and vector index files with it, and a replica that comes back builds them
//! again. On 4 replicated gateways with placement on, shard units placed on
//! their own (`SPRIGDB_ENGINE_SHARD_PLACEMENT=own`) and home leaders, so
//! every index is built on the tenant's home H:
//!
//! - a. a shard unit moved off H to the spare X: H holds no `idx/u<shard>`
//!   within 30 s, and H's other index files keep their count and checksums;
//! - b. moved back: every gateway's queries on the split table equal the
//!   whole table's, H builds the shard's index again, X holds none within
//!   30 s;
//! - c. only the tenant's leader changes (its home set to another voter, then
//!   back): H's index files keep their count and checksums;
//! - d. the tenant unit moved off H: no `idx/u<tenant>` nor `vidx/u<tenant>`
//!   on H within 30 s, its shards' files untouched; full-text and vector
//!   answers unchanged through every gateway;
//! - e. H killed, a shard moved off it while it is down, H started: no
//!   `idx/u<shard>` within 60 s of its readyz (the stale-replica sweep).
//!
//! Every step's failures are collected and reported at the end, so a run on
//! the old code shows each step's outcome.
//!
//! ```sh
//! export SPRIGDB_ENGINE_INSECURE_CLUSTER=true SPRIGDB_ENGINE_SHARD_PLACEMENT=own
//! SPRIG_LIVE_PLACEMENT=on tools/live/stack.sh up 4
//! tools/live/stack.sh tenant live
//! eval "$(tools/live/stack.sh env live | sed 's/^/export /')"
//! SPRIG_LIVE_STACK=$PWD/tools/live/stack.sh \
//!   cargo test -p sprig-gateway --test index_files_live -- --ignored --nocapture
//! ```
//!
//! Works in the database `ix_db` (dropped at the start).

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::too_many_lines,
    clippy::print_stdout,
    missing_docs
)]

use std::collections::{BTreeMap, BTreeSet};
use std::fmt::Write as _;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, Instant};

use mysql_async::prelude::Queryable;
use mysql_async::{Conn, OptsBuilder, SslOpts};
use serde_json::{Value, json};
use sprig_catalog::units;
use sprig_meta::{EtcdConfig, EtcdStore, MetaStore, Tier};
use tokio::io::{AsyncReadExt, AsyncWriteExt};

const DB: &str = "ix_db";
const ROWS: u64 = 600;
/// A departed replica's files go within this (the stale-replica sweep runs
/// every 10 s; the move pass every 2 s).
const GONE_WITHIN: Duration = Duration::from_secs(30);
/// After a restart: the node's raft, its directory and one sweep.
const GONE_AFTER_RESTART: Duration = Duration::from_secs(60);

const FT_TABLE: &str = "(id BIGINT PRIMARY KEY, title VARCHAR(200), body TEXT, \
    FULLTEXT KEY ft (title, body)) DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_uca1400_ai_ci";

const VOCAB: [&str; 16] = [
    "amber", "basil", "cedar", "delta", "ember", "fjord", "grove", "harbor", "indigo", "jasper",
    "kelp", "lumen", "maple", "nectar", "onyx", "pebble",
];

const QUERIES: [(bool, &str); 10] = [
    (false, "amber"),
    (false, "basil cedar"),
    (false, "delta ember fjord"),
    (false, "harbor"),
    (false, "maple nectar onyx"),
    (true, "+amber -basil"),
    (true, "+cedar +delta"),
    (true, "amb*"),
    (true, "\"grove harbor\""),
    (true, ">indigo <jasper"),
];

fn nodes() -> u64 {
    std::env::var("IX_GW")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(4)
}

fn var(k: &str) -> String {
    std::env::var(k).unwrap_or_else(|_| {
        panic!("{k} is not set (live: tools/live/stack.sh up 4 with placement on, and a tenant)")
    })
}

struct Env {
    global: Arc<dyn MetaStore>,
    dc: Arc<dyn MetaStore>,
    tenant: String,
    user: String,
    password: String,
    /// Per gateway: its MariaDB and HTTP addresses.
    gw: BTreeMap<u64, (String, String)>,
    /// The stack's state directory (`engine-<n>` per gateway).
    state: PathBuf,
}

async fn env() -> Env {
    let cfg = EtcdConfig::new(vec![var("SPRIG_LIVE_ETCD")]);
    let global: Arc<dyn MetaStore> =
        Arc::new(EtcdStore::connect(Tier::Global, &cfg).await.unwrap());
    let dc_id = sprig_common::ids::DcId::new(
        std::env::var("SPRIG_LIVE_DC").unwrap_or_else(|_| "dc-a".into()),
    )
    .unwrap();
    let dc: Arc<dyn MetaStore> = Arc::new(EtcdStore::connect(Tier::Dc(dc_id), &cfg).await.unwrap());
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
        dc,
        tenant: var("SPRIG_LIVE_TENANT"),
        user: var("SPRIG_LIVE_USER"),
        password: var("SPRIG_LIVE_PASSWORD"),
        gw,
        state: PathBuf::from(var("SPRIG_LIVE_STATE")),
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

    /// A connection through gateway `n`, retried for 60 s (a node starting,
    /// a leader moving).
    async fn conn(&self, n: u64, db: Option<&str>) -> Conn {
        let t0 = Instant::now();
        loop {
            match Conn::new(self.opts(n, db)).await {
                Ok(c) => return c,
                Err(e) => {
                    assert!(
                        t0.elapsed() < Duration::from_secs(60),
                        "gateway {n}: connect: {e}"
                    );
                    tokio::time::sleep(Duration::from_millis(500)).await;
                }
            }
        }
    }

    /// `POST /admin/v1/engine/shards:<action>` on the node that takes it.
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
            if st != 409 && st != 0 {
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

    async fn objects(&self, tenant: u64) -> BTreeSet<u64> {
        self.list(tenant).await["objects"]
            .as_array()
            .cloned()
            .unwrap_or_default()
            .iter()
            .filter_map(|o| o["object"].as_u64())
            .collect()
    }

    /// The shards of `object` (`shards:list`'s map).
    async fn shards_of(&self, tenant: u64, object: u64) -> Vec<u32> {
        self.list(tenant).await["objects"]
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
                t0.elapsed() < Duration::from_secs(120),
                "job {job} didn't cut over: {mine:?}"
            );
            tokio::time::sleep(Duration::from_millis(250)).await;
        }
    }

    /// Gateway `n`'s engine directory.
    fn engine_dir(&self, n: u64) -> PathBuf {
        self.state.join(format!("engine-{n}"))
    }

    /// Node `n`'s index files (full text and vector) with their sizes and
    /// checksums, but those of units in `skip`.
    fn index_files(&self, n: u64, skip: &[u64]) -> BTreeMap<String, (u64, u64)> {
        let mut out = BTreeMap::new();
        let base = self.engine_dir(n);
        for root in ["idx", "vidx"] {
            for u in std::fs::read_dir(base.join(root))
                .into_iter()
                .flatten()
                .flatten()
            {
                let name = u.file_name().to_string_lossy().to_string();
                let unit = name.strip_prefix('u').and_then(|x| x.parse::<u64>().ok());
                if unit.is_some_and(|x| skip.contains(&x)) {
                    continue;
                }
                walk(&base, &u.path(), &mut out);
            }
        }
        out
    }

    /// [`Env::index_files`] once two reads a second apart agree.
    async fn settled(&self, n: u64, skip: &[u64]) -> BTreeMap<String, (u64, u64)> {
        let t0 = Instant::now();
        let mut last = self.index_files(n, skip);
        loop {
            tokio::time::sleep(Duration::from_secs(1)).await;
            let now = self.index_files(n, skip);
            if now == last || t0.elapsed() > Duration::from_secs(60) {
                return now;
            }
            last = now;
        }
    }

    /// Node `n`'s files of `unit` (under `idx/u<unit>` and `vidx/u<unit>`).
    fn unit_files(&self, n: u64, unit: u64) -> Vec<String> {
        let mut out = BTreeMap::new();
        let base = self.engine_dir(n);
        for root in ["idx", "vidx"] {
            walk(&base, &base.join(root).join(format!("u{unit}")), &mut out);
        }
        out.into_keys().collect()
    }

    /// Waits until node `n` holds no file of `unit`: how long it took, or
    /// `None` after `limit`.
    async fn gone(&self, n: u64, unit: u64, limit: Duration) -> Option<Duration> {
        let t0 = Instant::now();
        loop {
            if self.unit_files(n, unit).is_empty() {
                return Some(t0.elapsed());
            }
            if t0.elapsed() >= limit {
                return None;
            }
            tokio::time::sleep(Duration::from_millis(250)).await;
        }
    }
}

/// FNV-1a.
fn checksum(b: &[u8]) -> u64 {
    let mut h: u64 = 0xcbf2_9ce4_8422_2325;
    for x in b {
        h ^= u64::from(*x);
        h = h.wrapping_mul(0x0100_0000_01b3);
    }
    h
}

fn walk(base: &Path, d: &Path, out: &mut BTreeMap<String, (u64, u64)>) {
    for e in std::fs::read_dir(d).into_iter().flatten().flatten() {
        let p = e.path();
        if p.is_dir() {
            walk(base, &p, out);
        } else if let Ok(b) = std::fs::read(&p) {
            let rel = p.strip_prefix(base).unwrap_or(&p).display().to_string();
            out.insert(rel, (b.len() as u64, checksum(&b)));
        }
    }
}

/// What differs between two file listings (for a failure message).
fn diff(a: &BTreeMap<String, (u64, u64)>, b: &BTreeMap<String, (u64, u64)>) -> String {
    let mut s = String::new();
    for (k, v) in a {
        match b.get(k) {
            None => {
                let _ = write!(s, " -{k}");
            }
            Some(w) if w != v => {
                let _ = write!(s, " ~{k}");
            }
            _ => {}
        }
    }
    for k in b.keys() {
        if !a.contains_key(k) {
            let _ = write!(s, " +{k}");
        }
    }
    s
}

async fn http(method: &str, addr: &str, path: &str, body: Option<&Value>) -> (u16, Value) {
    let b = body.map(Value::to_string).unwrap_or_default();
    let Ok(mut s) = tokio::net::TcpStream::connect(addr).await else {
        return (0, Value::Null);
    };
    let req = format!(
        "{method} {path} HTTP/1.0\r\nHost: {addr}\r\nContent-Type: application/json\r\n\
         Content-Length: {}\r\n\r\n{b}",
        b.len()
    );
    if s.write_all(req.as_bytes()).await.is_err() {
        return (0, Value::Null);
    }
    let mut out = Vec::new();
    let _ = s.read_to_end(&mut out).await;
    let text = String::from_utf8_lossy(&out);
    let status = text
        .split_whitespace()
        .nth(1)
        .and_then(|c| c.parse().ok())
        .unwrap_or(0);
    let body = text.split_once("\r\n\r\n").map_or("", |(_, b)| b);
    (status, serde_json::from_str(body).unwrap_or(Value::Null))
}

/// Gateway `n`'s readyz (`SPRIG_LIVE_PORT` + 90 + n) answers 200.
async fn ready(n: u64) -> bool {
    let base: u64 = std::env::var("SPRIG_LIVE_PORT")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(45_000);
    let addr = format!("127.0.0.1:{}", base + 90 + n);
    http("GET", &addr, "/readyz", None).await.0 == 200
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

/// The rows, the same every run: titles and bodies of words from
/// [`VOCAB`]; the vector `[id, 1, 2]`.
fn insert_sql(t: &str, vector: bool) -> String {
    let mut x: u64 = 0x2545_f491_4f6c_dd1d;
    let mut next = |n: usize| {
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        usize::try_from(x % n as u64).unwrap()
    };
    let mut q = if vector {
        format!("INSERT INTO {t} (id, body, v) VALUES ")
    } else {
        format!("INSERT INTO {t} (id, title, body) VALUES ")
    };
    for id in 0..ROWS {
        if id > 0 {
            q.push(',');
        }
        let mut words = |k: usize| {
            (0..k)
                .map(|_| VOCAB[next(VOCAB.len())])
                .collect::<Vec<_>>()
                .join(" ")
        };
        let title = words(1 + usize::try_from(id % 3).unwrap());
        let body = words(3 + usize::try_from(id % 5).unwrap());
        if vector {
            let _ = write!(q, "({id},'{body}',VEC_FromText('[{id},1,2]'))");
        } else {
            let _ = write!(q, "({id},'{title}','{body}')");
        }
    }
    q
}

fn against(boolean: bool, q: &str) -> String {
    let q = q.replace('\'', "''");
    if boolean {
        format!("MATCH(title, body) AGAINST ('{q}' IN BOOLEAN MODE)")
    } else {
        format!("MATCH(title, body) AGAINST ('{q}')")
    }
}

/// Rows of `sql`, retried on a retryable error for 60 s (a unit moving, a
/// leader changing, an index catching up).
async fn rows<T: mysql_async::prelude::FromRow + Send + 'static>(
    env: &Env,
    n: u64,
    sql: &str,
) -> Vec<T> {
    let t0 = Instant::now();
    loop {
        let mut c = env.conn(n, Some(DB)).await;
        match c.query::<T, _>(sql).await {
            Ok(v) => return v,
            Err(e) => {
                let m = e.to_string();
                println!("ix: gateway {n}: retrying after {m}");
                assert!(
                    t0.elapsed() < Duration::from_secs(60)
                        && ["39110", "39470", "1213", "39826", "39301", "39072"]
                            .iter()
                            .any(|c| m.contains(c)),
                    "gateway {n}: {sql}: {m}"
                );
                tokio::time::sleep(Duration::from_millis(500)).await;
            }
        }
    }
}

/// Through every gateway, every query on `fs` (split) answers as on `fw`
/// (whole): every row with its score as printed, and the best 10's scores.
/// Returns the rows found.
async fn compare(env: &Env, stage: &str) -> usize {
    let mut found = 0;
    for n in 1..=nodes() {
        for (boolean, q) in QUERIES {
            let m = against(boolean, q);
            let all = |t: &str| format!("SELECT id, CAST({m} AS CHAR) FROM {t} WHERE {m}");
            let mut w: Vec<(u64, String)> = rows(env, n, &all("fw")).await;
            let mut s: Vec<(u64, String)> = rows(env, n, &all("fs")).await;
            w.sort();
            s.sort();
            assert_eq!(
                w, s,
                "{stage}: gateway {n}: {q:?}: the rows or scores differ"
            );
            let top = |t: &str| {
                format!("SELECT CAST({m} AS CHAR) FROM {t} WHERE {m} ORDER BY {m} DESC LIMIT 10")
            };
            let wt: Vec<String> = rows(env, n, &top("fw")).await;
            let st: Vec<String> = rows(env, n, &top("fs")).await;
            assert_eq!(
                wt, st,
                "{stage}: gateway {n}: {q:?} LIMIT 10: the scores differ"
            );
            found += w.len();
        }
    }
    assert!(found > 0, "{stage}: the queries find rows");
    found
}

const VEC_QUERY: &str =
    "SELECT id FROM vt ORDER BY VEC_DISTANCE_EUCLIDEAN(v, VEC_FromText('[300.4,1,2]')) LIMIT 5";

/// The vector query's ids through every gateway.
async fn nearest_everywhere(env: &Env) -> Vec<Vec<u64>> {
    let mut out = Vec::new();
    for n in 1..=nodes() {
        out.push(rows::<u64>(env, n, VEC_QUERY).await);
    }
    out
}

/// Moves `unit` of `tenant` from `from` to `to` and waits for the move to
/// end (the descriptor lists `to`, not `from`). Returns how long it took.
async fn move_unit(env: &Env, tenant: u64, unit: u64, from: u64, to: u64) -> Duration {
    let t0 = Instant::now();
    loop {
        let r = if unit == tenant {
            units::start_move(env.dc.as_ref(), tenant, from, to, "test: SE2420").await
        } else {
            units::start_move_unit(env.dc.as_ref(), tenant, unit, from, to, "test: SE2420").await
        };
        match r {
            Ok(_) => break,
            Err(e) => {
                assert!(
                    t0.elapsed() < Duration::from_secs(60),
                    "move of unit {unit} {from} -> {to}: {e}"
                );
                tokio::time::sleep(Duration::from_millis(500)).await;
            }
        }
    }
    loop {
        let d = units::read_unit(env.dc.as_ref(), tenant, unit)
            .await
            .unwrap()
            .unwrap();
        if d.moving.is_none() && d.voters.contains(&to) && !d.voters.contains(&from) {
            break;
        }
        assert!(
            t0.elapsed() < Duration::from_secs(240),
            "unit {unit} didn't move {from} -> {to}: {d:?}"
        );
        tokio::time::sleep(Duration::from_millis(250)).await;
    }
    let took = t0.elapsed();
    println!("ix: unit {unit} moved {from} -> {to} in {took:?}");
    took
}

/// Failures, collected so every step runs and reports.
#[derive(Default)]
struct Fails(Vec<String>);

impl Fails {
    fn check(&mut self, ok: bool, what: impl Into<String>) {
        let what = what.into();
        if ok {
            println!("ix: PASS {what}");
        } else {
            println!("ix: FAIL {what}");
            self.0.push(what);
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "live: tools/live/stack.sh up 4 with placement on, SPRIGDB_ENGINE_SHARD_PLACEMENT=own, a tenant and SPRIG_LIVE_STACK"]
async fn ix_1_a_departed_replica_takes_its_index_files() {
    let env = env().await;
    let tenant = env.tenant_id().await;
    let mut fails = Fails::default();
    let mut c = env.conn(1, None).await;
    c.query_drop(format!("DROP DATABASE IF EXISTS {DB}"))
        .await
        .unwrap();
    c.query_drop(format!("CREATE DATABASE {DB}")).await.unwrap();
    c.query_drop(format!("USE {DB}")).await.unwrap();
    let before = env.objects(tenant).await;
    c.query_drop(format!("CREATE TABLE fs {FT_TABLE}"))
        .await
        .unwrap();
    c.query_drop(insert_sql("fs", false)).await.unwrap();
    // fs's object: the one new object holding rows.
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
        assert!(t0.elapsed() < Duration::from_secs(30), "objects: {new:?}");
        tokio::time::sleep(Duration::from_millis(300)).await;
    };
    c.query_drop(format!("CREATE TABLE fw {FT_TABLE}"))
        .await
        .unwrap();
    c.query_drop(insert_sql("fw", false)).await.unwrap();
    c.query_drop(
        "CREATE TABLE vt (id BIGINT PRIMARY KEY, body TEXT NOT NULL, v VECTOR(3) NOT NULL, \
         VECTOR INDEX (v))",
    )
    .await
    .unwrap();
    c.query_drop(insert_sql("vt", true)).await.unwrap();
    let (st, v) = env
        .shards("split", &json!({"tenant": tenant, "object": fs, "ways": 3}))
        .await;
    assert_eq!(st, 200, "split of fs ({fs}): {v}");
    env.retired(tenant, v["job"].as_u64().unwrap()).await;
    let shards: Vec<u64> = env
        .shards_of(tenant, fs)
        .await
        .into_iter()
        .map(|s| sprig_engine::shards::shard_unit(tenant, s).unwrap().0)
        .collect();
    println!("ix: fs (object {fs}) split three ways: shard units {shards:?}");
    assert_eq!(shards.len(), 3, "fs's shards");

    let d = units::read(env.dc.as_ref(), tenant).await.unwrap().unwrap();
    let home = d.home;
    let spare = (1..=nodes()).find(|n| !d.voters.contains(n)).unwrap();
    let other = *d.voters.iter().find(|v| **v != home).unwrap();
    println!(
        "ix: tenant {tenant}: voters {:?}, home {home}, spare {spare}",
        d.voters
    );
    let found = compare(&env, "split").await;
    let near0 = nearest_everywhere(&env).await;
    println!("ix: {found} rows found per round; nearest {near0:?}");
    assert!(
        near0.iter().all(|x| *x == near0[0]) && !near0[0].is_empty(),
        "the vector answers agree: {near0:?}"
    );
    // The home holds every index.
    tokio::time::sleep(Duration::from_secs(2)).await;
    for u in shards.iter().chain([&tenant]) {
        let f = env.unit_files(home, *u);
        println!("ix: node {home} holds {} files of unit {u}", f.len());
        assert!(!f.is_empty(), "node {home} holds unit {u}'s index files");
    }
    let vidx = env.engine_dir(home).join("vidx").join(format!("u{tenant}"));
    assert!(vidx.is_dir(), "node {home} holds the tenant's vector files");

    // a. A shard unit off the home.
    let s1 = shards[0];
    let d1 = units::read_unit(env.dc.as_ref(), tenant, s1)
        .await
        .unwrap()
        .unwrap();
    println!(
        "ix: shard unit {s1}: voters {:?}, home {}",
        d1.voters, d1.home
    );
    let to = (1..=nodes()).find(|n| !d1.voters.contains(n)).unwrap();
    let rest = env.settled(home, &[s1]).await;
    move_unit(&env, tenant, s1, home, to).await;
    let took = env.gone(home, s1, GONE_WITHIN).await;
    fails.check(
        took.is_some(),
        format!("a: node {home} dropped moved shard unit {s1}'s files ({took:?})"),
    );
    let now = env.index_files(home, &[s1]);
    fails.check(
        now == rest,
        format!(
            "a: node {home}'s other index files untouched ({} files;{})",
            rest.len(),
            diff(&rest, &now)
        ),
    );
    compare(&env, "a: moved off").await;

    // b. Back onto the home.
    let to_had = env.unit_files(to, s1).len();
    move_unit(&env, tenant, s1, to, home).await;
    let took = env.gone(to, s1, GONE_WITHIN).await;
    fails.check(
        took.is_some(),
        format!("b: node {to} dropped shard unit {s1}'s files, {to_had} before ({took:?})"),
    );
    let back = compare(&env, "b: moved back").await;
    fails.check(
        back == found,
        format!("b: rows found after the move back {back} = {found}"),
    );
    fails.check(
        !env.unit_files(home, s1).is_empty(),
        format!("b: node {home} built shard unit {s1}'s index again"),
    );

    // c. Only the tenant's leader changes: the home's files stay.
    let mine = env.settled(home, &[]).await;
    units::set_home(env.dc.as_ref(), tenant, other)
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_secs(15)).await;
    units::set_home(env.dc.as_ref(), tenant, home)
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_secs(15)).await;
    let now = env.index_files(home, &[]);
    fails.check(
        now == mine,
        format!(
            "c: a leader change left node {home}'s index files as they were ({} files;{})",
            mine.len(),
            diff(&mine, &now)
        ),
    );

    // d. The tenant unit off the home: its full-text and vector files go,
    //    its shards' stay.
    let shard_files = env.settled(home, &[tenant]).await;
    move_unit(&env, tenant, tenant, home, spare).await;
    let took = env.gone(home, tenant, GONE_WITHIN).await;
    fails.check(
        took.is_some(),
        format!(
            "d: node {home} dropped the tenant unit's idx and vidx files ({took:?}; left {:?})",
            env.unit_files(home, tenant).len()
        ),
    );
    let now = env.index_files(home, &[tenant]);
    fails.check(
        now == shard_files,
        format!(
            "d: node {home}'s shard files untouched ({} files;{})",
            shard_files.len(),
            diff(&shard_files, &now)
        ),
    );
    compare(&env, "d: tenant moved").await;
    let near = nearest_everywhere(&env).await;
    fails.check(
        near == near0,
        format!("d: vector answers {near:?} = {near0:?}"),
    );

    // e. A shard moved off the home while it is down; at its restart the
    //    stale-replica sweep drops it, files included.
    let s2 = shards[1];
    let d2 = units::read_unit(env.dc.as_ref(), tenant, s2)
        .await
        .unwrap()
        .unwrap();
    let to2 = (1..=nodes()).find(|n| !d2.voters.contains(n)).unwrap();
    fails.check(
        !env.unit_files(home, s2).is_empty(),
        format!("e: node {home} holds shard unit {s2}'s files before"),
    );
    stack("kill", home);
    move_unit(&env, tenant, s2, home, to2).await;
    stack("start", home);
    let t0 = Instant::now();
    while !ready(home).await {
        assert!(
            t0.elapsed() < Duration::from_secs(180),
            "gateway {home} didn't come back"
        );
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
    println!("ix: gateway {home} ready in {:?}", t0.elapsed());
    let took = env.gone(home, s2, GONE_AFTER_RESTART).await;
    fails.check(
        took.is_some(),
        format!("e: node {home} dropped shard unit {s2}'s files after its restart ({took:?})"),
    );
    compare(&env, "e: after the restart").await;

    println!("ix: done; {} failures", fails.0.len());
    assert!(fails.0.is_empty(), "failures: {:#?}", fails.0);
}
