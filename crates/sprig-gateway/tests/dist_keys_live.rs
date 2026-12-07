//! Distribution keys, table groups and presplit (N2P-12, SE1617) on a
//! cluster of replicated gateways:
//!
//! 1. `dk_1_a_table_group_splits_by_warehouse`: two TPC-C-like tables
//!    (orders by `(o_w_id, o_id)`, lines by `(ol_w_id, ol_o_id, ol_n)`)
//!    split together four ways by warehouse id. Both tables get the same
//!    ranges on the same shards, every row reads the same through every
//!    gateway, and writes of one warehouse's orders and lines after the
//!    split go through and read back.
//! 2. `dk_2_new_tables_are_presplit`: with the tenant's
//!    `placement.presplit = 4`, a new table is split into four shards
//!    before `CREATE TABLE` answers; `SHARDS=2` asks for two; rows written
//!    after read back through every gateway.
//!
//! Needs the local stack of `tools/live/stack.sh` with three gateways and
//! placement on, and a tenant made by `stack.sh tenant`:
//!
//! ```sh
//! SPRIG_LIVE_PLACEMENT=on SPRIGDB_ENGINE_INSECURE_CLUSTER=true tools/live/stack.sh up 3
//! tools/live/stack.sh tenant live
//! eval "$(tools/live/stack.sh env live | sed 's/^/export /')"
//! cargo test -p sprig-gateway --test dist_keys_live -- --ignored --nocapture --test-threads 1
//! ```
//!
//! Works in the databases `dk_db` and `dk_pre` (dropped at the start).

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::too_many_lines,
    clippy::print_stdout,
    missing_docs
)]

use std::collections::BTreeMap;
use std::fmt::Write as _;
use std::sync::Arc;
use std::time::{Duration, Instant};

use mysql_async::prelude::Queryable;
use mysql_async::{Conn, OptsBuilder, SslOpts};
use serde_json::{Value, json};
use sprig_meta::{EtcdConfig, EtcdStore, MetaStore, Tier};
use tokio::io::{AsyncReadExt, AsyncWriteExt};

const NODES: u64 = 3;
const WAREHOUSES: u64 = 20;
const ORDERS: u64 = 50;
const LINES: u64 = 5;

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
                    var(&format!("SPRIG_LIVE_GW{n}_MYSQL")),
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

    /// `SELECT COUNT(*), SUM(..)` style triple through gateway `n`,
    /// retried for up to 60 s (a shard's leader may still be moving).
    async fn triple(&self, n: u64, db: &str, sql: &str) -> (u64, u64, u64) {
        let t0 = Instant::now();
        loop {
            let r = match Conn::new(self.opts(n, Some(db))).await {
                Ok(mut c) => c.query_first::<(u64, u64, u64), _>(sql).await,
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

    /// `POST /admin/v1/engine/shards:<action>` on any gateway, retried on
    /// 39110 / 39470 (another node leads; a job is busy) for 60 s.
    async fn shards(&self, action: &str, body: &Value) -> Value {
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
            if st == 200 {
                return v;
            }
            // A refusal (400) is final; only 409 (another node leads, a job
            // is busy) is retried.
            assert!(
                st != 400 && t0.elapsed() < Duration::from_secs(60),
                "shards:{action} {body}: {st} {v}"
            );
            n = n % NODES + 1;
            tokio::time::sleep(Duration::from_millis(300)).await;
        }
    }

    /// `shards:list` from the node that answers with the most jobs and
    /// objects (the tenant's leader).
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

    /// The tenant's split jobs.
    async fn jobs(&self, tenant: u64) -> Vec<Value> {
        self.list(tenant).await["jobs"]
            .as_array()
            .cloned()
            .unwrap_or_default()
    }

    /// Job `job`'s entries once every one is retired (60 s).
    async fn retired(&self, tenant: u64, job: u64) -> Vec<Value> {
        let t0 = Instant::now();
        loop {
            let mine: Vec<Value> = self
                .jobs(tenant)
                .await
                .into_iter()
                .filter(|j| j["job"].as_u64() == Some(job))
                .collect();
            if !mine.is_empty() && mine.iter().all(|j| j["phase"] == "retired") {
                return mine;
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
        let body = json!({"scope": format!("tenant:{}", self.tenant), "value_text": value.to_string(), "reason": "dist_keys_live"});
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

const ORDERS_SUM: &str = "SELECT COUNT(*), SUM(o_w_id * 1000 + o_id), SUM(CRC32(o_v)) FROM o";
const LINES_SUM: &str =
    "SELECT COUNT(*), SUM(ol_w_id * 100000 + ol_o_id * 10 + ol_n), SUM(CRC32(ol_v)) FROM ol";

/// Orders `[o_from, o_to)` of every warehouse, and their lines.
async fn load(c: &mut Conn, o_from: u64, o_to: u64) {
    for w in 1..=WAREHOUSES {
        let mut q = String::from("INSERT INTO o (o_w_id, o_id, o_v) VALUES ");
        let mut l = String::from("INSERT INTO ol (ol_w_id, ol_o_id, ol_n, ol_v) VALUES ");
        for o in o_from..o_to {
            if o > o_from {
                q.push(',');
            }
            let _ = write!(q, "({w},{o},'o{w}-{o}')");
            for n in 0..LINES {
                if o > o_from || n > 0 {
                    l.push(',');
                }
                let _ = write!(l, "({w},{o},{n},'l{w}-{o}-{n}')");
            }
        }
        c.query_drop(q).await.unwrap();
        c.query_drop(l).await.unwrap();
    }
}

#[tokio::test]
#[ignore = "live: tools/live/stack.sh up 3 with placement on, and a tenant"]
async fn dk_1_a_table_group_splits_by_warehouse() {
    let env = env().await;
    let tenant = env.tenant_id().await;
    let mut c = env.conn(1, None).await;
    c.query_drop("DROP DATABASE IF EXISTS dk_db").await.unwrap();
    c.query_drop("CREATE DATABASE dk_db").await.unwrap();
    c.query_drop("USE dk_db").await.unwrap();
    c.query_drop(
        "CREATE TABLE o (o_w_id INT NOT NULL, o_id INT NOT NULL, o_v VARCHAR(40) NOT NULL, \
         PRIMARY KEY (o_w_id, o_id))",
    )
    .await
    .unwrap();
    c.query_drop(
        "CREATE TABLE ol (ol_w_id INT NOT NULL, ol_o_id INT NOT NULL, ol_n INT NOT NULL, \
         ol_v VARCHAR(40) NOT NULL, PRIMARY KEY (ol_w_id, ol_o_id, ol_n), KEY by_v (ol_v))",
    )
    .await
    .unwrap();
    load(&mut c, 0, ORDERS).await;
    let want_o = env.triple(1, "dk_db", ORDERS_SUM).await;
    let want_l = env.triple(1, "dk_db", LINES_SUM).await;
    assert_eq!(want_o.0, WAREHOUSES * ORDERS);
    assert_eq!(want_l.0, WAREHOUSES * ORDERS * LINES);

    // The two tables are the tenant's unsharded objects: lines five times
    // orders once sizes are known; until the store reports sizes (both 0),
    // by creation order (an object's id grows with it: lines came second).
    let mut objs: Vec<(u64, u64)> = env.list(tenant).await["objects"]
        .as_array()
        .cloned()
        .unwrap_or_default()
        .iter()
        .filter(|o| o["map"].is_null())
        .filter_map(|o| {
            Some((
                o["object"].as_u64()?,
                o["shard0_bytes"].as_u64().unwrap_or(0),
            ))
        })
        .collect();
    objs.sort_by_key(|(id, b)| std::cmp::Reverse((*b, *id)));
    let (lines, orders) = (objs[0].0, objs[1].0);
    println!("dk: tenant {tenant}: orders object {orders}, lines object {lines}; objects {objs:?}");

    // A key that isn't the primary key's leading column is refused.
    let (st, v) = http(
        "POST",
        &env.gw[&1].1,
        "/admin/v1/engine/shards:split",
        Some(&json!({"tenant": tenant, "object": orders, "by": ["o_id"], "ways": 2})),
    )
    .await;
    assert_ne!(st, 200, "o_id isn't the leading column: {v}");
    println!("dk: refused as it should be: {st} {v}");

    let t0 = Instant::now();
    let started = env
        .shards(
            "split",
            &json!({
                "tenant": tenant,
                "object": orders,
                "with": [lines],
                "by": {orders.to_string(): ["o_w_id"], lines.to_string(): ["ol_w_id"]},
                "ways": 4
            }),
        )
        .await;
    let job = started["job"].as_u64().unwrap();
    let done = env.retired(tenant, job).await;
    println!(
        "dk: group split {started}; cut over after {:?}: {done:?}",
        t0.elapsed()
    );
    // One job, one set of four targets, for both tables: equal ranges on
    // the same shards.
    assert_eq!(done.len(), 1, "one source, the tenant's unit: {done:?}");
    let objects: Vec<u64> = done[0]["objects"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(Value::as_u64)
        .collect();
    assert!(
        objects.contains(&orders) && objects.contains(&lines),
        "both tables in the job: {done:?}"
    );
    assert_eq!(
        done[0]["targets"].as_array().unwrap().len(),
        4,
        "four shards: {done:?}"
    );

    for n in 1..=NODES {
        assert_eq!(
            env.triple(n, "dk_db", ORDERS_SUM).await,
            want_o,
            "orders through gateway {n}"
        );
        assert_eq!(
            env.triple(n, "dk_db", LINES_SUM).await,
            want_l,
            "lines through gateway {n}"
        );
    }
    // One warehouse's rows read by its key, and through the lines' index.
    let one = env
        .triple(
            2,
            "dk_db",
            "SELECT COUNT(*), SUM(ol_o_id), SUM(ol_n) FROM ol WHERE ol_w_id = 7",
        )
        .await;
    assert_eq!(one.0, ORDERS * LINES);
    let by_index = env
        .triple(
            3,
            "dk_db",
            "SELECT COUNT(*), SUM(ol_o_id), SUM(ol_n) FROM ol WHERE ol_v LIKE 'l7-%'",
        )
        .await;
    assert_eq!(by_index, one, "the index finds the same rows");

    // New orders with their lines, one warehouse per transaction, through
    // every gateway.
    for n in 1..=NODES {
        let mut c = env.conn(n, Some("dk_db")).await;
        for w in 1..=WAREHOUSES {
            let o = ORDERS + n;
            let mut tx = c
                .start_transaction(mysql_async::TxOpts::default())
                .await
                .unwrap();
            tx.query_drop(format!("INSERT INTO o VALUES ({w},{o},'o{w}-{o}')"))
                .await
                .unwrap();
            let mut l = String::from("INSERT INTO ol VALUES ");
            for k in 0..LINES {
                if k > 0 {
                    l.push(',');
                }
                let _ = write!(l, "({w},{o},{k},'l{w}-{o}-{k}')");
            }
            tx.query_drop(l).await.unwrap();
            tx.commit().await.unwrap();
        }
    }
    let after_o = env.triple(1, "dk_db", ORDERS_SUM).await;
    let after_l = env.triple(1, "dk_db", LINES_SUM).await;
    assert_eq!(after_o.0, WAREHOUSES * (ORDERS + NODES));
    assert_eq!(after_l.0, WAREHOUSES * (ORDERS + NODES) * LINES);
    for n in 2..=NODES {
        assert_eq!(
            env.triple(n, "dk_db", ORDERS_SUM).await,
            after_o,
            "orders after, gateway {n}"
        );
        assert_eq!(
            env.triple(n, "dk_db", LINES_SUM).await,
            after_l,
            "lines after, gateway {n}"
        );
    }
    println!(
        "dk: group split by warehouse: rows equal through every gateway, writes after: {after_o:?} {after_l:?}"
    );
}

#[tokio::test]
#[ignore = "live: tools/live/stack.sh up 3 with placement on, and a tenant"]
async fn dk_2_new_tables_are_presplit() {
    let env = env().await;
    let tenant = env.tenant_id().await;
    env.set_tenant("placement.presplit", 4).await;
    // The setting reaches the gateways' caches.
    tokio::time::sleep(Duration::from_secs(3)).await;
    let mut c = env.conn(1, None).await;
    c.query_drop("DROP DATABASE IF EXISTS dk_pre")
        .await
        .unwrap();
    c.query_drop("CREATE DATABASE dk_pre").await.unwrap();
    c.query_drop("USE dk_pre").await.unwrap();
    let before: Vec<u64> = env
        .jobs(tenant)
        .await
        .iter()
        .filter_map(|j| j["job"].as_u64())
        .collect();
    let t0 = Instant::now();
    c.query_drop("CREATE TABLE p4 (id BIGINT PRIMARY KEY, v VARCHAR(40) NOT NULL)")
        .await
        .unwrap();
    let took4 = t0.elapsed();
    let t1 = Instant::now();
    c.query_drop("CREATE TABLE p2 (id BIGINT PRIMARY KEY, v VARCHAR(40) NOT NULL) SHARDS=2")
        .await
        .unwrap();
    let took2 = t1.elapsed();
    // The new jobs, in start order: each retired before CREATE TABLE
    // answered.
    let mut fresh: Vec<Value> = env
        .jobs(tenant)
        .await
        .into_iter()
        .filter(|j| j["job"].as_u64().is_some_and(|x| !before.contains(&x)))
        .collect();
    fresh.sort_by_key(|j| j["job"].as_u64());
    println!(
        "dk: presplit: new jobs {fresh:?}; CREATE TABLE took {took4:?} (setting 4), {took2:?} (SHARDS=2)"
    );
    assert_eq!(fresh.len(), 2, "{fresh:?}");
    assert!(
        fresh.iter().all(|j| j["phase"] == "retired"),
        "cut over before the answer: {fresh:?}"
    );
    assert_eq!(
        fresh[0]["targets"].as_array().unwrap().len(),
        4,
        "placement.presplit = 4: {fresh:?}"
    );
    assert_eq!(
        fresh[1]["targets"].as_array().unwrap().len(),
        2,
        "SHARDS=2 wins over the setting: {fresh:?}"
    );
    for t in ["p4", "p2"] {
        let mut q = format!("INSERT INTO {t} (id, v) VALUES ");
        for id in 0..2_000u64 {
            if id > 0 {
                q.push(',');
            }
            let _ = write!(q, "({id},'v{id}')");
        }
        c.query_drop(q).await.unwrap();
        let sql = format!("SELECT COUNT(*), SUM(id), SUM(CRC32(v)) FROM {t}");
        let want = env.triple(1, "dk_pre", &sql).await;
        assert_eq!(want.0, 2_000);
        for n in 2..=NODES {
            assert_eq!(
                env.triple(n, "dk_pre", &sql).await,
                want,
                "{t} through gateway {n}"
            );
        }
    }
    // Back to the default: a new table stays whole.
    env.set_tenant("placement.presplit", 0).await;
    tokio::time::sleep(Duration::from_secs(3)).await;
    c.query_drop("CREATE TABLE p0 (id BIGINT PRIMARY KEY)")
        .await
        .unwrap();
    let after: Vec<u64> = env
        .jobs(tenant)
        .await
        .iter()
        .filter_map(|j| j["job"].as_u64())
        .collect();
    let more: Vec<&u64> = after
        .iter()
        .filter(|x| !before.contains(x) && !fresh.iter().any(|j| j["job"].as_u64() == Some(**x)))
        .collect();
    assert!(
        more.is_empty(),
        "placement.presplit = 0: no split for a new table: {more:?}"
    );
    println!(
        "dk: presplit: 4 by the setting, 2 by SHARDS, none at 0; rows equal through every gateway"
    );
}
