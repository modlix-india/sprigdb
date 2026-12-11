//! A graph's data split by graph slot (N2 M15 step 4, SE1651), live on three
//! replicated gateways:
//!
//! 1. `gs_1_a_graph_splits_by_graph_slot`: a graph gets 300 nodes, about 600
//!    relationships, an index and a uniqueness constraint over Bolt; a set
//!    of reads (counts, hops of one to three steps both ways, an index
//!    lookup, ordering by id) is answered on every gateway. Its data is
//!    split three ways out of shard 1 (`shards:split` with `"object":
//!    "graph:<id>"`); the shards cover graph-slot ranges; every gateway
//!    answers the reads as before. Writes after the split go through every
//!    gateway: relationships between nodes of different shards (a commit
//!    across units), `MERGE`, `SET`, `DETACH DELETE`, a uniqueness clash
//!    refused; new relationship ids carry their source's slot. One shard
//!    splits again and the two halves merge back, with the reads checked
//!    after each; `DROP GRAPH` leaves nothing.
//!
//! Needs the local stack of `tools/live/stack.sh` with three gateways and
//! placement on, and a tenant made by `stack.sh tenant`:
//!
//! ```sh
//! SPRIG_LIVE_PLACEMENT=on SPRIGDB_ENGINE_INSECURE_CLUSTER=true tools/live/stack.sh up 3
//! tools/live/stack.sh tenant live
//! eval "$(tools/live/stack.sh env live | sed "s/=\(.*\)/='\1'/; s/^/export /")"
//! cargo test -p sprig-gateway --test graph_shards_live -- --ignored --nocapture
//! ```
//!
//! With `SPRIGDB_ENGINE_SHARD_LEADERS=spread SPRIGDB_ENGINE_REMOTE_PARTICIPANT=on
//! SPRIGDB_ENGINE_GLOBAL_SNAPSHOT=on` on the stack the shards' leaders spread
//! over the nodes and a hop into a shard led elsewhere reads there (S3).

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::too_many_lines,
    clippy::print_stdout,
    clippy::many_single_char_names,
    missing_docs
)]

use std::collections::BTreeSet;
use std::sync::Arc;
use std::time::{Duration, Instant};

use mysql_async::prelude::Queryable;
use mysql_async::{Conn, OptsBuilder, SslOpts};
use serde_json::{Value, json};
use sprig_meta::{EtcdConfig, EtcdStore, MetaStore, Tier};
use sprig_proto_bolt::PackValue;
use sprig_proto_bolt::client::BoltClient;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

const NODES: u64 = 3;
const DB: &str = "gsh";
const GRAPH: &str = "g";
/// Nodes in the graph.
const N: i64 = 300;
/// Graph slots (`sprig_engine::shards::rules::GRAPH_SLOTS`).
const SLOTS: u64 = 1024;

fn var(k: &str) -> String {
    std::env::var(k).unwrap_or_else(|_| panic!("{k} is not set: see the module's doc"))
}

async fn tenant_id() -> u64 {
    let cfg = EtcdConfig::new(vec![var("SPRIG_LIVE_ETCD")]);
    let global: Arc<dyn MetaStore> =
        Arc::new(EtcdStore::connect(Tier::Global, &cfg).await.unwrap());
    let tenant = var("SPRIG_LIVE_TENANT");
    let prefix = global.tier().key("tenants/").unwrap();
    let page = global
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
        if let Ok(r) = sprig_meta::Record::<sprig_gateway::inherited::DirEntry>::decode(&kv.value)
            && r.body.name == tenant
        {
            return r.body.tenant_id;
        }
    }
    panic!("no tenant {tenant} in the directory");
}

fn http_addr(n: u64) -> String {
    var(&format!("SPRIG_LIVE_GW{n}_HTTP"))
}

async fn http(method: &str, addr: &str, path: &str, body: Option<&Value>) -> (u16, Value) {
    let b = body.map(Value::to_string).unwrap_or_default();
    let mut s = TcpStream::connect(addr).await.unwrap();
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

/// `POST /admin/v1/engine/shards:<action>` on any gateway, retried on 409
/// (another node leads, a job is busy) for 60 s.
async fn shards(action: &str, body: &Value) -> Value {
    let t0 = Instant::now();
    let mut n = 1;
    loop {
        let (st, v) = http(
            "POST",
            &http_addr(n),
            &format!("/admin/v1/engine/shards:{action}"),
            Some(body),
        )
        .await;
        if st == 200 {
            return v;
        }
        assert!(
            st != 400 && t0.elapsed() < Duration::from_secs(60),
            "shards:{action} {body}: {st} {v}"
        );
        n = n % NODES + 1;
        tokio::time::sleep(Duration::from_millis(300)).await;
    }
}

/// `shards:list` from the node that answers with the most jobs.
async fn list(tenant: u64) -> Value {
    let mut best = Value::Null;
    let size = |v: &Value| v["jobs"].as_array().map_or(0, Vec::len);
    for n in 1..=NODES {
        let (st, v) = http(
            "POST",
            &http_addr(n),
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

/// Job `job` once retired everywhere it ran (60 s).
async fn retired(tenant: u64, job: u64) {
    let t0 = Instant::now();
    loop {
        let mine: Vec<Value> = list(tenant).await["jobs"]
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
            t0.elapsed() < Duration::from_secs(60),
            "job {job} didn't cut over: {mine:?}"
        );
        tokio::time::sleep(Duration::from_millis(250)).await;
    }
}

/// The graph's entry in `shards:list` (the last graph listed: the stack is
/// fresh, so it is this test's).
async fn graph_entry(tenant: u64) -> Value {
    list(tenant).await["objects"]
        .as_array()
        .cloned()
        .unwrap_or_default()
        .into_iter()
        .filter(|o| o.get("graph_id").is_some())
        .max_by_key(|o| o["graph_id"].as_u64())
        .unwrap_or_else(|| panic!("no graph in shards:list"))
}

/// The graph's shards in its map, by `lo`, each with its graph slots.
async fn graph_shards(tenant: u64) -> Vec<(u64, [u64; 2])> {
    graph_entry(tenant).await["map"]
        .as_array()
        .cloned()
        .unwrap_or_default()
        .iter()
        .map(|r| {
            (
                r["shard"].as_u64().unwrap(),
                [
                    r["graph_slots"][0].as_u64().unwrap(),
                    r["graph_slots"][1].as_u64().unwrap(),
                ],
            )
        })
        .collect()
}

fn show(v: &PackValue) -> String {
    match v {
        PackValue::Null => "null".into(),
        PackValue::Bool(b) => b.to_string(),
        PackValue::Int(i) => i.to_string(),
        PackValue::Float(f) => format!("{f:?}"),
        PackValue::String(s) => s.clone(),
        PackValue::List(l) => format!("[{}]", l.iter().map(show).collect::<Vec<_>>().join(", ")),
        other => format!("{other:?}"),
    }
}

/// A Bolt session on one gateway.
struct Bolt {
    c: BoltClient<TcpStream>,
    at: String,
}

impl Bolt {
    async fn login(n: u64) -> Self {
        let at = var(&format!("SPRIG_LIVE_GW{n}_BOLT"));
        let s = TcpStream::connect(&at).await.unwrap();
        let mut c = BoltClient::handshake(s, None).await.unwrap();
        c.login(&var("SPRIG_LIVE_USER"), &var("SPRIG_LIVE_PASSWORD"))
            .await
            .unwrap_or_else(|e| panic!("bolt login at {at}: {e}"));
        Self { c, at }
    }

    /// A statement's rows as text, or its failure; a failure that says to
    /// retry (a shard being split, a leader moving) is retried for 30 s.
    async fn try_rows(&mut self, q: &str) -> Result<Vec<String>, String> {
        let t0 = Instant::now();
        loop {
            let db = vec![("db", PackValue::str(format!("{DB}.{GRAPH}")))];
            match self.c.query(q, Vec::new(), db).await {
                Ok(r) => {
                    return Ok(r
                        .records
                        .iter()
                        .map(|rec| rec.iter().map(show).collect::<Vec<_>>().join("|"))
                        .collect());
                }
                Err(e) => {
                    let m = e.to_string();
                    let transient = m.contains("retry")
                        || m.contains("being split")
                        || m.contains("was split")
                        || m.contains("TransientError");
                    if !transient || t0.elapsed() > Duration::from_secs(30) {
                        return Err(m);
                    }
                    tokio::time::sleep(Duration::from_millis(200)).await;
                }
            }
        }
    }

    async fn rows(&mut self, q: &str) -> Vec<String> {
        let at = self.at.clone();
        self.try_rows(q)
            .await
            .unwrap_or_else(|e| panic!("{at}: {q}: {e}"))
    }
}

async fn wire() -> Conn {
    let addr = var("SPRIG_LIVE_GW1_MYSQL");
    let (host, port) = addr.split_once(':').unwrap();
    let opts = OptsBuilder::default()
        .ip_or_hostname(host)
        .tcp_port(port.parse().unwrap())
        .user(Some(var("SPRIG_LIVE_USER")))
        .pass(Some(var("SPRIG_LIVE_PASSWORD")))
        .prefer_socket(false)
        .stmt_cache_size(0)
        .ssl_opts(SslOpts::default().with_danger_accept_invalid_certs(true));
    Conn::new(opts).await.unwrap()
}

/// The reads every gateway must answer the same, before and after each
/// split and merge.
const READS: &[&str] = &[
    "MATCH (n:P) RETURN count(n), sum(n.i)",
    "MATCH (a:P)-[r:N]->(b:P) RETURN count(r), sum(r.w), sum(b.i)",
    "MATCH (a:P {i: 7})-[:N*1..3]->(b) RETURN DISTINCT b.i ORDER BY b.i",
    "MATCH (a:P)<-[:N]-(b:P) WHERE a.i = 120 RETURN b.i ORDER BY b.i",
    "MATCH (a:P {i: 64})-[:N]-(b) RETURN b.i ORDER BY b.i",
    "MATCH (p:P) WHERE p.i > 290 RETURN p.i, p.k ORDER BY p.i",
    "MATCH (p:P {k: 'k150'}) RETURN p.i",
    "MATCH (a:P)-[:N]->(b:P)-[:N]->(c:P) WHERE a.i = 3 RETURN c.i ORDER BY c.i",
    "MATCH (a:P) WHERE NOT (a)-[:N]->() RETURN a.i ORDER BY a.i",
    "MATCH ()-[r:N]->() RETURN r.w ORDER BY r.w DESC LIMIT 5",
];

/// Every read on every gateway, checked against `want` (the first
/// gateway's answers when `None`): the answers.
async fn reads_agree(
    bolts: &mut [Bolt],
    want: Option<&[Vec<String>]>,
    when: &str,
) -> Vec<Vec<String>> {
    let mut first: Vec<Vec<String>> = Vec::new();
    for (i, b) in bolts.iter_mut().enumerate() {
        for (j, q) in READS.iter().enumerate() {
            let got = b.rows(q).await;
            let base = want.map_or_else(|| first.get(j).cloned(), |w| Some(w[j].clone()));
            match base {
                Some(w) => assert_eq!(got, w, "{when}: gateway {} answers {q} differently", i + 1),
                None => first.push(got),
            }
        }
    }
    match want {
        Some(w) => w.to_vec(),
        None => first,
    }
}

#[ignore = "live: needs the stack of tools/live/stack.sh; see the module's doc"]
#[tokio::test]
async fn gs_1_a_graph_splits_by_graph_slot() {
    let tenant = tenant_id().await;
    let mut w = wire().await;
    w.query_drop(format!("CREATE DATABASE IF NOT EXISTS {DB}"))
        .await
        .unwrap();
    let _ = w
        .query_drop(format!("DROP GRAPH IF EXISTS {DB}.{GRAPH}"))
        .await;
    w.query_drop(format!("CREATE GRAPH {DB}.{GRAPH}"))
        .await
        .unwrap();
    let mut bolts = Vec::new();
    for n in 1..=NODES {
        bolts.push(Bolt::login(n).await);
    }
    let b = &mut bolts[0];
    b.rows("CREATE CONSTRAINT FOR (p:P) REQUIRE p.k IS UNIQUE")
        .await;
    b.rows("CREATE INDEX FOR (p:P) ON (p.i)").await;
    b.rows(&format!(
        "UNWIND range(1, {N}) AS i CREATE (:P {{i: i, k: 'k' + toString(i)}})"
    ))
    .await;
    b.rows(
        "MATCH (a:P), (b:P) WHERE b.i = a.i + 1 OR b.i = a.i * 2 CREATE (a)-[:N {w: a.i * 1000 + b.i}]->(b)",
    )
    .await;
    let before = reads_agree(&mut bolts, None, "before the split").await;
    println!(
        "reads before: {:?}",
        before.iter().map(Vec::len).collect::<Vec<_>>()
    );
    let max_rel: u64 = bolts[0].rows("MATCH ()-[r]->() RETURN max(id(r))").await[0]
        .parse()
        .unwrap();

    // The split: out of shard 1, three ways by graph slot.
    let g = graph_entry(tenant).await;
    let gid = g["graph_id"].as_u64().unwrap();
    assert!(g["map"].is_null(), "not split yet: {g}");
    let r = shards(
        "split",
        &json!({"tenant": tenant, "object": format!("graph:{gid}"), "ways": 3}),
    )
    .await;
    assert_eq!(r["sources"], json!([1]), "{r}");
    retired(tenant, r["job"].as_u64().unwrap()).await;
    let map = graph_shards(tenant).await;
    println!("graph {gid} split: {map:?}");
    assert_eq!(map.len(), 3, "{map:?}");
    assert_eq!(map[0].1[0], 0);
    assert_eq!(map[2].1[1], SLOTS - 1);
    assert!(
        map.windows(2).all(|w| w[0].1[1] + 1 == w[1].1[0]),
        "{map:?}"
    );
    reads_agree(&mut bolts, Some(&before), "after the split").await;

    // Writes through every gateway; new relationship ids carry their
    // source's slot.
    for (n, b) in bolts.iter_mut().enumerate() {
        let n = i64::try_from(n).unwrap();
        let rows = b
            .rows(&format!(
                "MATCH (a:P), (c:P) WHERE a.i = {} AND c.i IN [{}, {}] CREATE (a)-[r:X {{n: {n}}}]->(c) RETURN id(a), id(r)",
                10 + n,
                200 + n,
                250 + n
            ))
            .await;
        assert_eq!(rows.len(), 2, "{rows:?}");
        for row in rows {
            let (a, r) = row.split_once('|').unwrap();
            let (a, r): (u64, u64) = (a.parse().unwrap(), r.parse().unwrap());
            assert!(r > max_rel, "a new relationship id {r} above {max_rel}");
            assert_eq!(
                r % SLOTS,
                a % SLOTS,
                "relationship {r} carries node {a}'s slot"
            );
        }
        b.rows(&format!(
            "MERGE (m:P {{k: 'merged{n}'}}) ON CREATE SET m.i = {} RETURN m.i",
            1000 + n
        ))
        .await;
        b.rows(&format!(
            "MERGE (m:P {{k: 'merged{n}'}}) ON MATCH SET m.seen = true RETURN m.seen"
        ))
        .await;
        b.rows(&format!(
            "MATCH (p:P {{i: {}}}) SET p.tag = 'gw{n}'",
            30 + n
        ))
        .await;
    }
    let b = &mut bolts[1];
    assert_eq!(
        b.rows("MATCH (a:P)-[r:X]->(c) RETURN count(r), sum(r.n)")
            .await,
        ["6|6"]
    );
    assert_eq!(
        b.rows("MATCH (p:P) WHERE p.tag IS NOT NULL RETURN p.i, p.tag ORDER BY p.i")
            .await,
        ["30|gw0", "31|gw1", "32|gw2"]
    );
    assert_eq!(
        b.rows("MATCH (m:P) WHERE m.seen RETURN count(m)").await,
        ["3"]
    );
    let clash = b.try_rows("CREATE (:P {i: 9999, k: 'k5'})").await;
    assert!(
        clash.as_ref().is_err_and(
            |e| e.contains("ConstraintValidationFailed") || e.contains("already exists")
        ),
        "a uniqueness clash across shards: {clash:?}"
    );
    // Undo the extra writes so the reads match `before` again.
    b.rows("MATCH (m:P) WHERE m.k STARTS WITH 'merged' DETACH DELETE m")
        .await;
    b.rows("MATCH ()-[r:X]->() DELETE r").await;
    b.rows("MATCH (p:P) WHERE p.tag IS NOT NULL REMOVE p.tag")
        .await;
    reads_agree(&mut bolts, Some(&before), "after writes on the split graph").await;

    // One shard splits again, then the halves merge back.
    let (s0, _) = graph_shards(tenant).await[0];
    let r = shards("split", &json!({"tenant": tenant, "shard": s0, "ways": 2})).await;
    retired(tenant, r["job"].as_u64().unwrap()).await;
    let map = graph_shards(tenant).await;
    println!("shard {s0} split again: {map:?}");
    assert_eq!(map.len(), 4, "{map:?}");
    reads_agree(&mut bolts, Some(&before), "after a shard split again").await;
    let (a, b2) = (map[0].0, map[1].0);
    let r = shards("merge", &json!({"tenant": tenant, "shards": [a, b2]})).await;
    retired(tenant, r["job"].as_u64().unwrap()).await;
    let map = graph_shards(tenant).await;
    println!("shards {a} and {b2} merged: {map:?}");
    assert_eq!(map.len(), 3, "{map:?}");
    reads_agree(&mut bolts, Some(&before), "after a merge").await;

    // A detach delete of a node with relationships in other shards.
    let b = &mut bolts[2];
    b.rows("MATCH (a:P {i: 64}) DETACH DELETE a").await;
    assert_eq!(b.rows("MATCH (a:P {i: 64}) RETURN count(a)").await, ["0"]);
    assert_eq!(
        b.rows(
            "MATCH (a:P)-[:N]-(b:P) WHERE b.i IN [32, 63, 65, 128] AND a.i = 64 RETURN count(*)"
        )
        .await,
        ["0"]
    );
    let seen: BTreeSet<String> = bolts[0]
        .rows("MATCH (a:P)-[:N]->(b:P) WHERE a.i = 63 OR b.i = 128 RETURN a.i, b.i")
        .await
        .into_iter()
        .collect();
    assert!(
        !seen.is_empty(),
        "the neighbours keep their other relationships"
    );
    assert!(
        !seen.iter().any(|s| s.split('|').any(|x| x == "64")),
        "{seen:?}"
    );

    // DROP GRAPH: nothing left in any shard.
    w.query_drop(format!("DROP GRAPH {DB}.{GRAPH}"))
        .await
        .unwrap();
    println!("gs_1 done: graph {gid}, final map {map:?}");
}
