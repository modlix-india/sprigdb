//! The Redis Cluster presentation of a sharded Redis database (N2 M15
//! step 2b, SE1647), live on three replicated gateways with spread shard
//! leaders:
//!
//! 1. `rc_1_cluster_mode_presents_shard_leaders`: database 0 is split four
//!    ways. With `redis.cluster_mode` off, `CLUSTER SLOTS` answers one node
//!    and every gateway serves every key (no `MOVED`). With it on for the
//!    tenant, every gateway answers the same `CLUSTER SLOTS` (four slot
//!    ranges covering 16384 slots, each named by a gateway's Redis
//!    address), `CLUSTER NODES` lists the three gateways with this one as
//!    `myself`, and a key whose slot another gateway serves is answered
//!    `MOVED <slot> <host:port>` naming the range's node; a small cluster
//!    client following `MOVED` reads and writes every key at its slot's
//!    node, which serves it without `MOVED`. `MSET` over two shards runs
//!    on the first key's node (a superset of Redis Cluster's `CROSSSLOT`).
//!    Off again: no `MOVED`.
//!
//! Needs the local stack of `tools/live/stack.sh` with three gateways and
//! placement on, and a tenant made by `stack.sh tenant`:
//!
//! ```sh
//! SPRIG_LIVE_PLACEMENT=on SPRIGDB_ENGINE_INSECURE_CLUSTER=true SPRIGDB_ENGINE_SHARD_LEADERS=spread \
//!   SPRIGDB_ENGINE_REMOTE_PARTICIPANT=on SPRIGDB_ENGINE_GLOBAL_SNAPSHOT=on tools/live/stack.sh up 3
//! tools/live/stack.sh tenant live
//! eval "$(tools/live/stack.sh env live | sed "s/=\(.*\)/='\1'/; s/^/export /")"
//! cargo test -p sprig-gateway --test redis_cluster_live -- --ignored --nocapture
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

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::time::{Duration, Instant};

use mysql_async::prelude::Queryable;
use serde_json::{Value, json};
use sprig_meta::{EtcdConfig, EtcdStore, MetaStore, Tier};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

const NODES: u64 = 3;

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

async fn connect(addr: &str, name: &str) -> Raw {
    let user = var("SPRIG_LIVE_USER");
    let user = user
        .split_once('.')
        .map_or(user.as_str(), |(_, u)| u)
        .to_owned();
    Raw::connect(addr, &user, &var("SPRIG_LIVE_PASSWORD"), name).await
}

fn redis_addr(n: u64) -> String {
    var(&format!("SPRIG_LIVE_GW{n}_REDIS"))
}

/// A command retried while the answer is TRYAGAIN (a shard's leader
/// moving), for up to 30 s; any other error is returned.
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
            _ => return r,
        }
    }
}

/// The slot ranges `CLUSTER SLOTS` gives: `(first, last, host:port, id)`.
fn slot_map(r: &Reply) -> Vec<(u64, u64, String, String)> {
    let Reply::Array(ranges) = r else {
        panic!("CLUSTER SLOTS: {r:?}")
    };
    let mut out: Vec<_> = ranges
        .iter()
        .map(|x| {
            let Reply::Array(v) = x else {
                panic!("a slot range: {x:?}")
            };
            let Reply::Array(node) = &v[2] else {
                panic!("a range's node: {x:?}")
            };
            (
                u64::try_from(v[0].int()).unwrap(),
                u64::try_from(v[1].int()).unwrap(),
                format!("{}:{}", node[0].bulk().unwrap(), node[1].int()),
                node[2].bulk().unwrap(),
            )
        })
        .collect();
    out.sort();
    out
}

fn owner(map: &[(u64, u64, String, String)], slot: u16) -> String {
    let s = u64::from(slot);
    map.iter()
        .find(|(a, b, _, _)| (*a..=*b).contains(&s))
        .map_or_else(
            || panic!("slot {slot} in no range: {map:?}"),
            |x| x.2.clone(),
        )
}

/// `PUT /admin/v1/settings/redis.cluster_mode` for the tenant, retried on
/// 503; then waits out the gateways' one-second cache.
async fn cluster_mode(tenant: &str, on: bool) {
    let body = json!({"scope": format!("tenant:{tenant}"), "value_text": on.to_string(), "reason": "redis_cluster_live"});
    let t0 = Instant::now();
    loop {
        let (st, v) = http(
            "PUT",
            &http_addr(1),
            "/admin/v1/settings/redis.cluster_mode",
            Some(&body),
        )
        .await;
        if (200..300).contains(&st) {
            break;
        }
        assert!(
            st == 503 && t0.elapsed() < Duration::from_secs(30),
            "set redis.cluster_mode: {st} {v}"
        );
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
    tokio::time::sleep(Duration::from_secs(3)).await;
}

/// A minimal cluster client: one connection per node, the slot map from
/// `CLUSTER SLOTS`, `MOVED` followed (and the map read again).
struct Client {
    conns: BTreeMap<String, Raw>,
    map: Vec<(u64, u64, String, String)>,
    moved: usize,
}

impl Client {
    async fn conn(&mut self, addr: &str) -> &mut Raw {
        if !self.conns.contains_key(addr) {
            let c = connect(addr, "rc-client").await;
            self.conns.insert(addr.to_owned(), c);
        }
        self.conns.get_mut(addr).unwrap()
    }

    async fn refresh(&mut self) {
        let any = self
            .map
            .first()
            .map_or_else(|| redis_addr(1), |x| x.2.clone());
        let r = run(self.conn(&any).await, &["CLUSTER", "SLOTS"]).await;
        self.map = slot_map(&r);
    }

    /// Runs `args` (first key at 1) at its slot's node.
    async fn cmd(&mut self, args: &[&str]) -> Reply {
        let slot = sprig_engine::shards::redis_slot(args[1].as_bytes());
        let mut addr = owner(&self.map, slot);
        for _ in 0..6 {
            let r = run(self.conn(&addr).await, args).await;
            match &r {
                Reply::Err(e) if e.starts_with("MOVED ") => {
                    self.moved += 1;
                    let mut p = e.split(' ');
                    let (_, s, to) = (p.next(), p.next().unwrap(), p.next().unwrap());
                    assert_eq!(s, slot.to_string(), "MOVED names the key's slot: {e}");
                    addr = to.to_owned();
                    self.refresh().await;
                }
                _ => return r,
            }
        }
        panic!("{args:?}: MOVED six times");
    }
}

#[tokio::test]
#[ignore = "needs the live stack (see the module's doc)"]
async fn rc_1_cluster_mode_presents_shard_leaders() {
    let env = Env::new().await;
    let tenant = env.tenant_id().await;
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
    let keys: Vec<String> = (0..240u32)
        .map(|i| {
            if i.is_multiple_of(5) {
                format!("{{g{}}}:k{i}", i % 3)
            } else {
                format!("k{i}")
            }
        })
        .collect();
    let mut c = connect(&redis_addr(1), "rc-1").await;
    for k in &keys {
        assert_eq!(
            run(&mut c, &["SET", k, &format!("v:{k}")]).await,
            Reply::Ok("OK".into())
        );
    }
    let started = shards(
        "split",
        &json!({"tenant": tenant, "object": "redis:0", "ways": 4}),
    )
    .await;
    let job = started["job"].as_u64().unwrap();
    retired(tenant, job).await;
    println!("rs: split {started} cut over");

    // Cluster mode off: one node, every key served by every gateway.
    for n in 1..=NODES {
        let mut g = connect(&redis_addr(n), &format!("rc-off-{n}")).await;
        let map = slot_map(&run(&mut g, &["CLUSTER", "SLOTS"]).await);
        assert_eq!(
            map.len(),
            1,
            "gw{n}: one node without cluster mode: {map:?}"
        );
        for k in keys.iter().step_by(3) {
            assert_eq!(
                run(&mut g, &["GET", k]).await.bulk(),
                Some(format!("v:{k}")),
                "gw{n}: {k} without cluster mode"
            );
        }
    }

    // Cluster mode on: every gateway shows the same shard leaders.
    cluster_mode(&env.tenant, true).await;
    let gateways: BTreeSet<String> = (1..=NODES).map(redis_addr).collect();
    let t0 = Instant::now();
    let map = loop {
        let mut maps = Vec::new();
        for n in 1..=NODES {
            let mut g = connect(&redis_addr(n), &format!("rc-on-{n}")).await;
            maps.push(slot_map(&run(&mut g, &["CLUSTER", "SLOTS"]).await));
        }
        // Shard leaders spread only once the nodes' leadership movers
        // ask (each waits out its first 10 s after a start, then looks
        // every 500 ms): the map is read until it shows them, as asserted
        // below, or 30 s pass.
        let spread = maps[0].iter().map(|x| &x.2).collect::<BTreeSet<_>>().len() > 1;
        if maps.iter().all(|m| *m == maps[0] && m.len() == 4) && spread {
            println!("rs: spread leaders after {:?}", t0.elapsed());
            break maps.swap_remove(0);
        }
        if t0.elapsed() > Duration::from_secs(30) {
            assert!(
                maps.iter().all(|m| *m == maps[0] && m.len() == 4),
                "the gateways' CLUSTER SLOTS differ: {maps:?}"
            );
            break maps.swap_remove(0);
        }
        tokio::time::sleep(Duration::from_millis(500)).await;
    };
    println!("rs: CLUSTER SLOTS {map:?}");
    let mut next = 0;
    for (a, b, addr, id) in &map {
        assert_eq!(*a, next, "ranges in order: {map:?}");
        next = b + 1;
        assert!(gateways.contains(addr), "{addr} is a gateway: {gateways:?}");
        assert_eq!(id.len(), 40, "a 40-character node id");
    }
    assert_eq!(next, 16_384, "every slot covered: {map:?}");
    let serving: BTreeSet<&String> = map.iter().map(|x| &x.2).collect();
    assert!(serving.len() > 1, "spread leaders: {map:?}");
    for n in 1..=NODES {
        let mut g = connect(&redis_addr(n), &format!("rc-nodes-{n}")).await;
        let text = run(&mut g, &["CLUSTER", "NODES"]).await.bulk().unwrap();
        let lines: Vec<&str> = text.lines().collect();
        assert_eq!(lines.len(), 3, "gw{n}: CLUSTER NODES {text}");
        let mine: Vec<&&str> = lines.iter().filter(|l| l.contains("myself")).collect();
        assert_eq!(mine.len(), 1, "gw{n}: one myself line: {text}");
        assert!(
            mine[0].contains(&format!(" {}@", redis_addr(n))),
            "gw{n}: myself is this gateway: {text}"
        );
        let myid = run(&mut g, &["CLUSTER", "MYID"]).await.bulk().unwrap();
        assert!(mine[0].starts_with(&myid), "gw{n}: MYID {myid}: {text}");
        let info = run(&mut g, &["CLUSTER", "INFO"]).await.bulk().unwrap();
        assert!(info.contains("cluster_state:ok"), "gw{n}: {info}");
    }

    // A key another gateway serves is MOVED there; there it is served.
    let mut moved = 0;
    for n in 1..=NODES {
        let mut g = connect(&redis_addr(n), &format!("rc-moved-{n}")).await;
        for k in &keys {
            let slot = sprig_engine::shards::redis_slot(k.as_bytes());
            let at = owner(&map, slot);
            let r = run(&mut g, &["GET", k]).await;
            if at == redis_addr(n) {
                assert_eq!(r.bulk(), Some(format!("v:{k}")), "gw{n} serves {k}");
            } else {
                assert_eq!(
                    r,
                    Reply::Err(format!("MOVED {slot} {at}")),
                    "gw{n}: {k} (slot {slot}) is served at {at}"
                );
                moved += 1;
            }
        }
    }
    assert!(moved > 0, "some keys were MOVED");
    println!("rs: {moved} MOVED answers, each naming the range's node");

    // A cluster client reads and writes every key at its slot's node.
    let mut cl = Client {
        conns: BTreeMap::new(),
        map: map.clone(),
        moved: 0,
    };
    for k in &keys {
        assert_eq!(cl.cmd(&["GET", k]).await.bulk(), Some(format!("v:{k}")));
        assert_eq!(
            cl.cmd(&["SET", k, &format!("w:{k}")]).await,
            Reply::Ok("OK".into())
        );
    }
    for k in &keys {
        assert_eq!(cl.cmd(&["GET", k]).await.bulk(), Some(format!("w:{k}")));
    }
    // (A leadership the balancer moved meanwhile is followed by MOVED.)
    println!("rs: the client followed {} MOVED answers", cl.moved);
    // MSET over two shards, sent to the first key's node: served there.
    let first = &keys[1];
    let s1 = owner(&map, sprig_engine::shards::redis_slot(first.as_bytes()));
    let other = keys
        .iter()
        .find(|k| owner(&map, sprig_engine::shards::redis_slot(k.as_bytes())) != s1)
        .unwrap();
    assert_eq!(
        cl.cmd(&["MSET", first, "m1", other, "m2"]).await,
        Reply::Ok("OK".into()),
        "MSET across shards"
    );
    assert_eq!(cl.cmd(&["GET", first]).await.bulk().as_deref(), Some("m1"));
    assert_eq!(cl.cmd(&["GET", other]).await.bulk().as_deref(), Some("m2"));
    println!(
        "rs: the cluster client wrote and read {} keys at their nodes",
        keys.len()
    );

    // Off again: no MOVED, on any gateway.
    cluster_mode(&env.tenant, false).await;
    for n in 1..=NODES {
        let mut g = connect(&redis_addr(n), &format!("rc-off2-{n}")).await;
        for k in keys.iter().step_by(5) {
            let r = run(&mut g, &["GET", k]).await;
            assert!(matches!(r, Reply::Bulk(Some(_))), "gw{n}: {k}: {r:?}");
        }
    }
}
