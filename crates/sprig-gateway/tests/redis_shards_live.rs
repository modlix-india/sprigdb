//! Redis databases split by hash slot (N2 M15 step 2a, SE1645, SE1646), live
//! on three replicated gateways with spread shard leaders and the remote
//! participant on:
//!
//! 1. `rs_1_a_database_splits_by_hash_slot`: keys of every type (strings,
//!    and hashes, lists, sorted sets and sets big enough to keep their
//!    elements apart) are written, database 0 is split four ways
//!    (`shards:split` with `"object": "redis:0"`); the shards cover slot
//!    ranges; every key reads back the same through every gateway
//!    (`DBSIZE`, a full `SCAN`, point reads, collection sizes); writes
//!    after the split go through every gateway, including `MSET` and
//!    `MULTI/EXEC` over keys of several shards (a superset of Redis
//!    Cluster, which answers `CROSSSLOT`), and read back; `FLUSHDB`
//!    empties every shard.
//!
//! Needs the local stack of `tools/live/stack.sh` with three gateways and
//! placement on, and a tenant made by `stack.sh tenant`:
//!
//! ```sh
//! SPRIG_LIVE_PLACEMENT=on SPRIGDB_ENGINE_INSECURE_CLUSTER=true SPRIGDB_ENGINE_SHARD_LEADERS=spread \
//!   SPRIGDB_ENGINE_REMOTE_PARTICIPANT=on SPRIGDB_ENGINE_GLOBAL_SNAPSHOT=on tools/live/stack.sh up 3
//! tools/live/stack.sh tenant live
//! eval "$(tools/live/stack.sh env live | sed "s/=\(.*\)/='\1'/; s/^/export /")"
//! cargo test -p sprig-gateway --test redis_shards_live -- --ignored --nocapture
//! ```

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::too_many_lines,
    clippy::print_stdout,
    clippy::cast_possible_wrap,
    clippy::many_single_char_names,
    missing_docs
)]

use std::collections::BTreeSet;
use std::sync::Arc;
use std::time::{Duration, Instant};

use mysql_async::prelude::Queryable;
use serde_json::{Value, json};
use sprig_meta::{EtcdConfig, EtcdStore, MetaStore, Tier};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

const NODES: u64 = 3;
/// Big collections: past the inline limit, so their elements are entries
/// of their own under a uid.
const BIG: usize = 300;

fn var(k: &str) -> String {
    std::env::var(k).unwrap_or_else(|_| panic!("{k} is not set: see the module's doc"))
}

/// A Redis reply, as far as this test needs.
#[derive(Debug, Clone, PartialEq, Eq)]
enum Reply {
    Ok(String),
    Err(String),
    Int(i64),
    Bulk(Option<Vec<u8>>),
    Array(Vec<Reply>),
}

/// One raw RESP2 connection, so a reconnect can't hide: the test fails if
/// the server closes it.
struct Raw {
    s: TcpStream,
    buf: Vec<u8>,
}

impl Raw {
    async fn connect(addr: &str, user: &str, pw: &str, name: &str) -> Self {
        let s = TcpStream::connect(addr).await.unwrap();
        let mut r = Self { s, buf: Vec::new() };
        let user = format!("{}.{user}", var("SPRIG_LIVE_TENANT"));
        let a = r.cmd(&["AUTH", &user, pw]).await;
        assert_eq!(a, Reply::Ok("OK".into()), "AUTH as {user} at {addr}");
        let n = r.cmd(&["CLIENT", "SETNAME", name]).await;
        assert_eq!(n, Reply::Ok("OK".into()), "CLIENT SETNAME");
        r
    }

    async fn cmd(&mut self, args: &[&str]) -> Reply {
        let mut out = format!("*{}\r\n", args.len()).into_bytes();
        for a in args {
            out.extend_from_slice(format!("${}\r\n{a}\r\n", a.len()).as_bytes());
        }
        self.s.write_all(&out).await.unwrap();
        tokio::time::timeout(Duration::from_secs(20), self.reply())
            .await
            .expect("a reply within 20 s")
    }

    async fn line(&mut self) -> String {
        loop {
            if let Some(i) = self.buf.windows(2).position(|w| w == b"\r\n") {
                let l = String::from_utf8_lossy(&self.buf[..i]).into_owned();
                self.buf.drain(..i + 2);
                return l;
            }
            self.fill().await;
        }
    }

    async fn fill(&mut self) {
        let mut b = [0u8; 4096];
        let n = self.s.read(&mut b).await.unwrap();
        assert!(
            n > 0,
            "the server closed the connection (a reconnect would be needed)"
        );
        self.buf.extend_from_slice(&b[..n]);
    }

    fn reply(&mut self) -> std::pin::Pin<Box<dyn std::future::Future<Output = Reply> + Send + '_>> {
        Box::pin(async move {
            let l = self.line().await;
            let (t, rest) = l.split_at(1);
            match t {
                "+" => Reply::Ok(rest.to_owned()),
                "-" => Reply::Err(rest.to_owned()),
                ":" => Reply::Int(rest.parse().unwrap()),
                "$" => {
                    let n: i64 = rest.parse().unwrap();
                    if n < 0 {
                        return Reply::Bulk(None);
                    }
                    let n = usize::try_from(n).unwrap();
                    while self.buf.len() < n + 2 {
                        self.fill().await;
                    }
                    let v = self.buf[..n].to_vec();
                    self.buf.drain(..n + 2);
                    Reply::Bulk(Some(v))
                }
                "*" => {
                    let n: i64 = rest.parse().unwrap();
                    let mut v = Vec::new();
                    for _ in 0..n.max(0) {
                        v.push(self.reply().await);
                    }
                    Reply::Array(v)
                }
                other => panic!("unexpected reply type {other}: {l}"),
            }
        })
    }
}

impl Reply {
    fn int(&self) -> i64 {
        match self {
            Reply::Int(i) => *i,
            other => panic!("not an integer: {other:?}"),
        }
    }

    fn bulk(&self) -> Option<String> {
        match self {
            Reply::Bulk(b) => b.as_ref().map(|v| String::from_utf8_lossy(v).into_owned()),
            other => panic!("not a bulk string: {other:?}"),
        }
    }

    fn len(&self) -> usize {
        match self {
            Reply::Array(v) => v.len(),
            other => panic!("not an array: {other:?}"),
        }
    }
}

struct Env {
    global: Arc<dyn MetaStore>,
    tenant: String,
}

impl Env {
    async fn new() -> Self {
        let cfg = EtcdConfig::new(vec![var("SPRIG_LIVE_ETCD")]);
        Env {
            global: Arc::new(EtcdStore::connect(Tier::Global, &cfg).await.unwrap()),
            tenant: var("SPRIG_LIVE_TENANT"),
        }
    }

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
}

fn http_addr(n: u64) -> String {
    var(&format!("SPRIG_LIVE_GW{n}_HTTP"))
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
async fn retired(tenant: u64, job: u64) -> Vec<Value> {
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
            return mine;
        }
        assert!(
            t0.elapsed() < Duration::from_secs(60),
            "job {job} didn't cut over: {mine:?}"
        );
        tokio::time::sleep(Duration::from_millis(250)).await;
    }
}

async fn redis(n: u64) -> Raw {
    let user = var("SPRIG_LIVE_USER");
    let user = user
        .split_once('.')
        .map_or(user.as_str(), |(_, u)| u)
        .to_owned();
    Raw::connect(
        &var(&format!("SPRIG_LIVE_GW{n}_REDIS")),
        &user,
        &var("SPRIG_LIVE_PASSWORD"),
        &format!("rs-{n}"),
    )
    .await
}

/// A command retried while the answer is TRYAGAIN (a shard's leader
/// moving), for up to 30 s.
async fn run(c: &mut Raw, args: &[&str]) -> Reply {
    let t0 = Instant::now();
    loop {
        let r = c.cmd(args).await;
        match &r {
            Reply::Err(e)
                if e.starts_with("TRYAGAIN") && t0.elapsed() < Duration::from_secs(30) =>
            {
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
            Reply::Err(e) => panic!("{args:?}: {e}"),
            _ => return r,
        }
    }
}

/// Every key a full `SCAN` returns.
async fn scan_all(c: &mut Raw) -> BTreeSet<String> {
    let mut keys = BTreeSet::new();
    let mut cursor = "0".to_owned();
    loop {
        let r = run(c, &["SCAN", &cursor, "COUNT", "100"]).await;
        let Reply::Array(v) = r else {
            panic!("SCAN: {r:?}")
        };
        cursor = v[0].bulk().unwrap();
        let Reply::Array(ks) = &v[1] else {
            panic!("SCAN keys: {v:?}")
        };
        for k in ks {
            assert!(keys.insert(k.bulk().unwrap()), "SCAN returned a key twice");
        }
        if cursor == "0" {
            return keys;
        }
    }
}

/// What every gateway must read back.
async fn check(c: &mut Raw, n: u64, strings: usize, extra: &[(String, String)]) -> usize {
    let size = usize::try_from(run(c, &["DBSIZE"]).await.int()).unwrap();
    let scanned = scan_all(c).await;
    assert_eq!(scanned.len(), size, "gw{n}: SCAN against DBSIZE");
    for i in (0..strings).step_by(7) {
        let v = run(c, &["GET", &format!("s:{i}")]).await.bulk();
        assert_eq!(v, Some(format!("v{i}")), "gw{n}: s:{i}");
    }
    for k in 0..4 {
        assert_eq!(
            run(c, &["HLEN", &format!("h:{k}")]).await.int(),
            BIG as i64,
            "gw{n} h:{k}"
        );
        assert_eq!(
            run(c, &["LLEN", &format!("l:{k}")]).await.int(),
            BIG as i64,
            "gw{n} l:{k}"
        );
        assert_eq!(
            run(c, &["ZCARD", &format!("z:{k}")]).await.int(),
            BIG as i64,
            "gw{n} z:{k}"
        );
        assert_eq!(
            run(c, &["SCARD", &format!("t:{k}")]).await.int(),
            BIG as i64,
            "gw{n} t:{k}"
        );
        let all = run(c, &["HGETALL", &format!("h:{k}")]).await;
        assert_eq!(all.len(), 2 * BIG, "gw{n}: HGETALL h:{k}");
        let r = run(c, &["ZRANGE", &format!("z:{k}"), "0", "-1"]).await;
        assert_eq!(r.len(), BIG, "gw{n}: ZRANGE z:{k}");
    }
    for (k, v) in extra {
        assert_eq!(
            run(c, &["GET", k]).await.bulk().as_deref(),
            Some(v.as_str()),
            "gw{n}: {k}"
        );
    }
    size
}

#[tokio::test]
#[ignore = "needs the live stack (see the module's doc)"]
async fn rs_1_a_database_splits_by_hash_slot() {
    let env = Env::new().await;
    let tenant = env.tenant_id().await;
    // The Redis databases' SQL database.
    let mut sql = mysql_async::Conn::new(
        mysql_async::OptsBuilder::default()
            .ip_or_hostname(var("SPRIG_LIVE_GW1_MYSQL").rsplit_once(':').unwrap().0)
            .tcp_port(
                var("SPRIG_LIVE_GW1_MYSQL")
                    .rsplit_once(':')
                    .unwrap()
                    .1
                    .parse()
                    .unwrap(),
            )
            .user(Some(var("SPRIG_LIVE_USER")))
            .pass(Some(var("SPRIG_LIVE_PASSWORD")))
            .ssl_opts(Some(
                mysql_async::SslOpts::default().with_danger_accept_invalid_certs(true),
            )),
    )
    .await
    .unwrap();
    sql.query_drop("CREATE DATABASE IF NOT EXISTS redis")
        .await
        .unwrap();
    let mut c = redis(1).await;
    run(&mut c, &["FLUSHDB"]).await;
    let strings = 400;
    for i in 0..strings {
        run(&mut c, &["SET", &format!("s:{i}"), &format!("v{i}")]).await;
    }
    for k in 0..4 {
        for chunk in (0..BIG).collect::<Vec<_>>().chunks(100) {
            let mut h = vec!["HSET".to_owned(), format!("h:{k}")];
            let mut l = vec!["RPUSH".to_owned(), format!("l:{k}")];
            let mut z = vec!["ZADD".to_owned(), format!("z:{k}")];
            let mut t = vec!["SADD".to_owned(), format!("t:{k}")];
            for i in chunk {
                h.extend([format!("f{i}"), format!("x{i}")]);
                l.push(format!("i{i}"));
                z.extend([i.to_string(), format!("m{i}")]);
                t.push(format!("m{i}"));
            }
            for cmd in [h, l, z, t] {
                let a: Vec<&str> = cmd.iter().map(String::as_str).collect();
                run(&mut c, &a).await;
            }
        }
    }
    let before = check(&mut c, 1, strings, &[]).await;
    println!("rs: tenant {tenant}: {before} keys before the split");

    // A Redis database's object can't join a table group, and a slot
    // range splits only on slot boundaries (the engine checks the rule).
    let t0 = Instant::now();
    let started = shards(
        "split",
        &json!({"tenant": tenant, "object": "redis:0", "ways": 4}),
    )
    .await;
    let job = started["job"].as_u64().unwrap();
    let done = retired(tenant, job).await;
    println!(
        "rs: split {started}; cut over after {:?}: {done:?}",
        t0.elapsed()
    );
    let l = list(tenant).await;
    let db0 = l["objects"]
        .as_array()
        .unwrap()
        .iter()
        .find(|o| o["redis_db"] == 0)
        .unwrap_or_else(|| panic!("database 0 is sharded: {l}"))
        .clone();
    let ranges = db0["map"].as_array().unwrap().clone();
    assert_eq!(ranges.len(), 4, "four shards: {db0}");
    let mut next = 0;
    for r in &ranges {
        assert_eq!(
            r["slots"][0].as_u64(),
            Some(next),
            "slot ranges in order: {db0}"
        );
        next = r["slots"][1].as_u64().unwrap() + 1;
    }
    assert_eq!(next, 16_384, "every slot covered: {db0}");
    println!("rs: database 0's shards: {ranges:?}");

    // Every gateway reads the same.
    for n in 1..=NODES {
        let mut g = redis(n).await;
        assert_eq!(
            check(&mut g, n, strings, &[]).await,
            before,
            "gw{n}: DBSIZE"
        );
    }

    // Writes after the split, through every gateway: single keys, a
    // multi-key command and a transaction over keys of several shards.
    let mut extra = Vec::new();
    for n in 1..=NODES {
        let mut g = redis(n).await;
        for i in 0..30 {
            let (k, v) = (format!("a:{n}:{i}"), format!("w{n}.{i}"));
            run(&mut g, &["SET", &k, &v]).await;
            extra.push((k, v));
        }
        let keys: Vec<String> = (0..8).map(|i| format!("m:{n}:{i}")).collect();
        let slots: BTreeSet<u16> = keys
            .iter()
            .map(|k| sprig_engine::shards::redis_slot(k.as_bytes()))
            .collect();
        assert!(slots.len() > 1, "the keys span slots: {slots:?}");
        let mut mset = vec!["MSET".to_owned()];
        for k in &keys {
            mset.extend([k.clone(), format!("{k}=1")]);
            extra.push((k.clone(), format!("{k}=1")));
        }
        let a: Vec<&str> = mset.iter().map(String::as_str).collect();
        assert_eq!(
            run(&mut g, &a).await,
            Reply::Ok("OK".into()),
            "gw{n}: MSET across slots"
        );
        let got = run(&mut g, &["MGET", &keys[0], &keys[3], &keys[7]]).await;
        assert_eq!(got.len(), 3);
        assert_eq!(run(&mut g, &["MULTI"]).await, Reply::Ok("OK".into()));
        for i in 0..6 {
            let k = format!("x:{n}:{i}");
            assert_eq!(g.cmd(&["SET", &k, "tx"]).await, Reply::Ok("QUEUED".into()));
            extra.push((k, "tx".to_owned()));
        }
        let r = g.cmd(&["EXEC"]).await;
        assert_eq!(r.len(), 6, "gw{n}: EXEC across shards: {r:?}");
        // A new big collection gets a uid of its key's slot.
        for i in 0..BIG {
            run(&mut g, &["HSET", &format!("hn:{n}"), &format!("f{i}"), "1"]).await;
        }
    }
    for n in 1..=NODES {
        let mut g = redis(n).await;
        let size = check(&mut g, n, strings, &extra).await;
        assert_eq!(
            size,
            before + extra.len() + 3,
            "gw{n}: DBSIZE after the writes"
        );
        for m in 1..=NODES {
            assert_eq!(
                run(&mut g, &["HLEN", &format!("hn:{m}")]).await.int(),
                BIG as i64
            );
        }
    }
    println!(
        "rs: {} writes after the split read back through every gateway",
        extra.len()
    );

    // FLUSHDB empties every shard.
    run(&mut c, &["FLUSHDB"]).await;
    for n in 1..=NODES {
        let mut g = redis(n).await;
        assert_eq!(
            run(&mut g, &["DBSIZE"]).await.int(),
            0,
            "gw{n}: DBSIZE after FLUSHDB"
        );
        assert!(scan_all(&mut g).await.is_empty());
    }
}

/// A command with its own reply limit (`FLUSHDB` is timed, not cut at the
/// 20 s of [`Raw::cmd`]), retried while the answer is TRYAGAIN.
async fn run_within(c: &mut Raw, args: &[&str], limit: Duration) -> Reply {
    let t0 = Instant::now();
    loop {
        let mut out = format!("*{}\r\n", args.len()).into_bytes();
        for a in args {
            out.extend_from_slice(format!("${}\r\n{a}\r\n", a.len()).as_bytes());
        }
        c.s.write_all(&out).await.unwrap();
        let r = tokio::time::timeout(limit, c.reply())
            .await
            .unwrap_or_else(|_| panic!("{args:?}: no reply within {limit:?}"));
        match &r {
            Reply::Err(e) if e.starts_with("TRYAGAIN") && t0.elapsed() < limit => {
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
            Reply::Err(e) => panic!("{args:?}: {e}"),
            _ => return r,
        }
    }
}

/// Gateway `n`'s counters and histograms whose names start with `prefix`,
/// summed by name and labels (the readyz port serves `/metrics`); empty
/// without `SPRIG_LIVE_PORT`.
async fn metrics(n: u64, prefix: &str) -> std::collections::BTreeMap<String, f64> {
    let mut out = std::collections::BTreeMap::new();
    let Ok(base) = std::env::var("SPRIG_LIVE_PORT") else {
        return out;
    };
    let port = base.parse::<u64>().unwrap() + 90 + n;
    let Ok(mut s) = tokio::net::TcpStream::connect(format!("127.0.0.1:{port}")).await else {
        return out;
    };
    let req = format!("GET /metrics HTTP/1.0\r\nHost: 127.0.0.1:{port}\r\n\r\n");
    s.write_all(req.as_bytes()).await.unwrap();
    let mut body = Vec::new();
    s.read_to_end(&mut body).await.unwrap();
    for l in String::from_utf8_lossy(&body).lines() {
        if l.starts_with('#') || !l.starts_with(prefix) {
            continue;
        }
        if let Some((k, v)) = l.rsplit_once(' ')
            && let Ok(v) = v.parse::<f64>()
        {
            *out.entry(k.to_owned()).or_insert(0.0) += v;
        }
    }
    out
}

/// What changed in a gateway's remote-participant counters since `was`.
fn delta(
    was: &std::collections::BTreeMap<String, f64>,
    now: &std::collections::BTreeMap<String, f64>,
) -> String {
    now.iter()
        .filter(|(k, _)| k.contains("_sum") || k.contains("_count") || k.contains("_total"))
        .filter_map(|(k, v)| {
            let d = v - was.get(k).copied().unwrap_or(0.0);
            (d > 0.0).then(|| format!("{k}={d:.3}"))
        })
        .collect::<Vec<_>>()
        .join(" ")
}

/// The node leading each of `units`, as the gateways report them (0: no
/// leader known).
async fn leaders(units: &[u64]) -> Vec<u64> {
    let mut out = vec![0; units.len()];
    for n in 1..=NODES {
        let (st, v) = http("GET", &http_addr(n), "/admin/v1/engine/units", None).await;
        if st != 200 {
            continue;
        }
        for u in v["units"].as_array().into_iter().flatten() {
            if let Some(i) = units.iter().position(|x| Some(*x) == u["unit"].as_u64())
                && u["leading"] == true
            {
                out[i] = v["node"].as_u64().unwrap_or(0);
            }
        }
    }
    out
}

/// Waits (60 s at most) until `units` are led by three nodes, as spread
/// shard leaders place them, so a `FLUSHDB` meets shards led elsewhere
/// wherever it runs (writes from one node draw shards' leadership to it
/// for a while, SE1600). Their leaders.
async fn spread(units: &[u64]) -> Vec<u64> {
    let t0 = Instant::now();
    loop {
        let l = leaders(units).await;
        let distinct: BTreeSet<u64> = l.iter().copied().filter(|x| *x != 0).collect();
        if distinct.len() >= 3 || t0.elapsed() > Duration::from_secs(60) {
            return l;
        }
        tokio::time::sleep(Duration::from_millis(250)).await;
    }
}

/// Every gateway's remote-participant counters.
async fn all_metrics() -> Vec<std::collections::BTreeMap<String, f64>> {
    let mut v = Vec::new();
    for n in 1..=NODES {
        v.push(metrics(n, "sprig_unit_peer_participant").await);
    }
    v
}

/// Writes `keys` string keys (`MSET`, 500 a command) and 4 hashes of
/// [`BIG`] fields to the connection's database.
async fn fill(c: &mut Raw, keys: usize) {
    for chunk in (0..keys).collect::<Vec<_>>().chunks(500) {
        let mut m = vec!["MSET".to_owned()];
        for i in chunk {
            m.extend([format!("f:{i}"), format!("v{i}")]);
        }
        let a: Vec<&str> = m.iter().map(String::as_str).collect();
        assert_eq!(run(c, &a).await, Reply::Ok("OK".into()), "MSET");
    }
    for k in 0..4 {
        let mut h = vec!["HSET".to_owned(), format!("fh:{k}")];
        for i in 0..BIG {
            h.extend([format!("f{i}"), format!("x{i}")]);
        }
        let a: Vec<&str> = h.iter().map(String::as_str).collect();
        run(c, &a).await;
    }
}

/// 2. `FLUSHDB` of a database split four ways (shard leaders spread)
/// against the same database unsplit, at `RS2_SIZES` string keys (default
/// 2,000, 8,000 and 20,000) plus four big hashes (SE2400). Prints each
/// time with gateway 1's remote-participant calls, and holds the split
/// database's `FLUSHDB` of the largest size to `RS2_BOUND_MS` (default
/// 8,000 ms) and to `RS2_RATIO` (default 3) times the unsplit one's.
#[tokio::test]
#[ignore = "needs the live stack (see the module's doc)"]
async fn rs_2_flushdb_of_a_split_database_scales() {
    let env = Env::new().await;
    let tenant = env.tenant_id().await;
    let sizes: Vec<usize> = std::env::var("RS2_SIZES")
        .unwrap_or_else(|_| "2000,8000,20000".into())
        .split(',')
        .map(|s| s.trim().parse().unwrap())
        .collect();
    let bound = Duration::from_millis(
        std::env::var("RS2_BOUND_MS")
            .ok()
            .and_then(|v| v.parse().ok())
            .unwrap_or(8_000),
    );
    let ratio: f64 = std::env::var("RS2_RATIO")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(3.0);
    let (plain, split) = ("2", "3");
    let mut c = redis(1).await;
    // Database 3 split four ways, from a few keys.
    run(&mut c, &["SELECT", split]).await;
    run(&mut c, &["FLUSHDB"]).await;
    let sharded = |l: &Value| {
        l["objects"]
            .as_array()
            .is_some_and(|v| v.iter().any(|o| o["redis_db"] == 3))
    };
    if !sharded(&list(tenant).await) {
        fill(&mut c, 200).await;
        let started = shards(
            "split",
            &json!({"tenant": tenant, "object": "redis:3", "ways": 4}),
        )
        .await;
        retired(tenant, started["job"].as_u64().unwrap()).await;
    }
    let l = list(tenant).await;
    assert!(sharded(&l), "database 3 is split");
    let units: Vec<u64> = l["objects"]
        .as_array()
        .unwrap()
        .iter()
        .find(|o| o["redis_db"] == 3)
        .unwrap()["map"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|r| r["unit"].as_u64())
        .collect();
    assert_eq!(units.len(), 4, "database 3's shard units: {l}");
    let mut times = Vec::new();
    for &n in &sizes {
        for db in [plain, split] {
            run(&mut c, &["SELECT", db]).await;
            run_within(&mut c, &["FLUSHDB"], Duration::from_secs(300)).await;
            fill(&mut c, n).await;
            let size = run(&mut c, &["DBSIZE"]).await.int();
            assert_eq!(size, i64::try_from(n + 4).unwrap(), "db {db}: DBSIZE");
            let led = if db == split {
                spread(&units).await
            } else {
                Vec::new()
            };
            let was = all_metrics().await;
            let t0 = Instant::now();
            run_within(&mut c, &["FLUSHDB"], Duration::from_secs(300)).await;
            let took = t0.elapsed();
            let now = all_metrics().await;
            let calls: Vec<String> = (0..was.len())
                .map(|i| format!("gw{}[{}]", i + 1, delta(&was[i], &now[i])))
                .collect();
            println!(
                "rs2: db {db} ({}) keys {n}: FLUSHDB {} ms; shard leaders {led:?}; {}",
                if db == split { "4 units" } else { "1 unit" },
                took.as_millis(),
                calls.join(" ")
            );
            for g in 1..=NODES {
                let mut r = redis(g).await;
                run(&mut r, &["SELECT", db]).await;
                assert_eq!(
                    run(&mut r, &["DBSIZE"]).await.int(),
                    0,
                    "gw{g}: db {db} after FLUSHDB"
                );
            }
            times.push((n, db, took));
        }
    }
    let n = *sizes.iter().max().unwrap();
    let at = |db: &str| {
        times
            .iter()
            .find(|(k, d, _)| *k == n && *d == db)
            .map(|t| t.2)
            .unwrap()
    };
    let (p, s) = (at(plain), at(split));
    println!(
        "rs2: RESULT keys {n}: split {} ms, unsplit {} ms, ratio {:.2}",
        s.as_millis(),
        p.as_millis(),
        s.as_secs_f64() / p.as_secs_f64().max(0.001)
    );
    assert!(
        s <= bound,
        "FLUSHDB of {n} keys over 4 units took {s:?} (bound {bound:?})"
    );
    assert!(
        s.as_secs_f64() <= ratio * p.as_secs_f64().max(0.2),
        "FLUSHDB over 4 units {s:?} against {p:?} on one unit (ratio bound {ratio})"
    );
}
