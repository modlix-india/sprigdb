//! SE1654 (N2 M15 step 7, the refusal first): full-text, search and vector
//! index files stay beside the tenant's unit, so on three replicated
//! gateways with placement on:
//!
//! - a table with a `FULLTEXT` or `VECTOR` key doesn't split (39471 naming
//!   the key's kind);
//! - a split table gets no `FULLTEXT` key (`ALTER TABLE ... ADD FULLTEXT`,
//!   `CREATE FULLTEXT INDEX`), no `VECTOR` key and no search index
//!   (`CREATE SEARCH INDEX`);
//! - `CREATE TABLE ... SHARDS=2` with a `FULLTEXT` key is refused, while the
//!   tenant's `placement.presplit` leaves such a table whole (and still
//!   splits a plain one), and `MATCH` answers the same through every
//!   gateway.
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
use sprig_meta::{EtcdConfig, EtcdStore, MetaStore, Tier};
use tokio::io::{AsyncReadExt, AsyncWriteExt};

const NODES: u64 = 3;
const DB: &str = "ss_db";
const ROWS: u64 = 300;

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
    let gw = (1..=NODES)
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
            n = n % NODES + 1;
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
        for n in 1..=NODES {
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
    assert!(m.contains(says) && m.contains("index files"), "{sql}: {m}");
    println!("ss: refused as it should be: {sql}\n    -> {m}");
}

#[tokio::test]
#[ignore = "live: tools/live/stack.sh up 3 with placement on, and a tenant"]
async fn ss_1_index_files_keep_tables_whole() {
    let env = env().await;
    let tenant = env.tenant_id().await;
    env.set_tenant("placement.presplit", 0).await;
    let mut c = env.conn(1, None).await;
    c.query_drop(format!("DROP DATABASE IF EXISTS {DB}"))
        .await
        .unwrap();
    c.query_drop(format!("CREATE DATABASE {DB}")).await.unwrap();
    c.query_drop(format!("USE {DB}")).await.unwrap();

    // 1. Tables with index files don't split; a plain one does.
    let ft = table(
        &env,
        &mut c,
        tenant,
        "CREATE TABLE ft (id BIGINT PRIMARY KEY, body TEXT NOT NULL, FULLTEXT KEY fb (body))",
        "ft",
        false,
    )
    .await;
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
    println!("ss: tenant {tenant}: objects ft {ft}, vt {vt}, pl {pl}, pv {pv}");
    for (object, kind) in [(ft, "FULLTEXT"), (vt, "VECTOR")] {
        let (st, v) = env
            .shards(
                "split",
                &json!({"tenant": tenant, "object": object, "ways": 2}),
            )
            .await;
        let m = v.to_string();
        assert!(
            st == 400 && m.contains(&format!("has a {kind} index")) && m.contains("index files"),
            "split of {object}: {st} {m}"
        );
        println!("ss: split of {object} refused: {st} {m}");
    }
    for object in [pl, pv] {
        let (st, v) = env
            .shards(
                "split",
                &json!({"tenant": tenant, "object": object, "ways": 2}),
            )
            .await;
        assert_eq!(st, 200, "split of {object}: {v}");
        env.retired(tenant, v["job"].as_u64().unwrap()).await;
    }
    println!("ss: pl and pv split two ways");

    // 2. A split table gets no full-text, vector or search index.
    refused(
        &mut c,
        "ALTER TABLE pl ADD FULLTEXT KEY fx (body)",
        "is split into shard units",
    )
    .await;
    refused(
        &mut c,
        "CREATE FULLTEXT INDEX fx ON pl (body)",
        "is split into shard units",
    )
    .await;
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
    // Other changes of a split table still go (a plain index).
    c.query_drop("ALTER TABLE pl ADD INDEX kb (body(10))")
        .await
        .unwrap();

    // 3. SHARDS with a FULLTEXT key is refused; presplit passes it by.
    refused(
        &mut c,
        "CREATE TABLE fs (id BIGINT PRIMARY KEY, body TEXT NOT NULL, FULLTEXT KEY fb (body)) \
         SHARDS=2",
        "asks for SHARDS 2",
    )
    .await;
    env.set_tenant("placement.presplit", 2).await;
    tokio::time::sleep(Duration::from_secs(3)).await;
    let jobs0 = env.jobs(tenant).await;
    c.query_drop(
        "CREATE TABLE fp (id BIGINT PRIMARY KEY, body TEXT NOT NULL, FULLTEXT KEY fb (body))",
    )
    .await
    .unwrap();
    let jobs1 = env.jobs(tenant).await;
    assert_eq!(jobs0, jobs1, "a FULLTEXT table stays whole under presplit");
    c.query_drop("CREATE TABLE pp (id BIGINT PRIMARY KEY, body TEXT NOT NULL)")
        .await
        .unwrap();
    let jobs2 = env.jobs(tenant).await;
    assert_eq!(
        jobs2.difference(&jobs1).count(),
        1,
        "a plain table is still presplit: {jobs1:?} -> {jobs2:?}"
    );
    env.set_tenant("placement.presplit", 0).await;
    fill(&mut c, "fp", false).await;

    // 4. MATCH over the whole tables answers alike through every gateway.
    let want = ROWS.div_ceil(3);
    for t in ["ft", "fp"] {
        let sql = format!("SELECT COUNT(*) FROM {t} WHERE MATCH(body) AGAINST ('alpha')");
        for n in 1..=NODES {
            assert_eq!(env.number(n, &sql).await, want, "{t} through gateway {n}");
        }
    }
    println!("ss: MATCH counts {want} 'alpha' rows in ft and fp through every gateway");
}
