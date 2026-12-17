//! Redis Cluster shard leaders under own shard placement (SE2392, the
//! check SE2390 asked for), live on four replicated gateways with spread
//! shard leaders, sessions anywhere and own placement: the tenant's unit
//! is on three of them, the fourth holds no copy of it.
//!
//! `rp_1_a_redis_shard_moved_off_the_tenants_copies_keeps_serving`: database
//! 0 is split four ways and `redis.cluster_mode` is on. Every shard unit
//! moves off one of the tenant's voters (not its home) to the spare node,
//! so the spread rule may lead some there, on a node that can't load the
//! tenant's catalog (39110), as SE2257 found for queues. Then a cluster
//! client (`CLUSTER SLOTS`, `MOVED` followed) must read and write every key
//! within [`SERVE`] of the move's end, every gateway must answer the same
//! `CLUSTER SLOTS`, a client logged in at the spare node must read
//! every key there, and every moved shard must be led on a node holding a
//! copy of the tenant's unit (SE2392: a Redis database's shards are led
//! as queue shards are, SE2390; before, a client sent to the spare node
//! was answered `MOVED` to that node forever).
//!
//! ```sh
//! SPRIG_LIVE_PLACEMENT=on SPRIGDB_ENGINE_SHARD_PLACEMENT=own SPRIGDB_ENGINE_SESSIONS_ANYWHERE=on \
//!   SPRIGDB_ENGINE_SHARD_LEADERS=spread SPRIGDB_ENGINE_REMOTE_PARTICIPANT=on \
//!   SPRIGDB_ENGINE_GLOBAL_SNAPSHOT=on SPRIGDB_ENGINE_INSECURE_CLUSTER=true tools/live/stack.sh up 4
//! tools/live/stack.sh tenant live
//! tools/live/stack.sh ctl settings set balancer.mode off --scope dc:dc-a --reason test --yes
//! eval "$(tools/live/stack.sh env live | sed "s/=\(.*\)/='\1'/; s/^/export /")"
//! cargo test -p sprig-gateway --test redis_cluster_placed_live -- --ignored --nocapture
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

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::{Duration, Instant};

use mysql_async::prelude::Queryable;
use serde_json::{Value, json};
use sprig_catalog::units;
use sprig_meta::{EtcdConfig, EtcdStore, MetaStore, Tier};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

const NODES: u64 = 4;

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
                    println!("rp: {args:?} at {addr}: {e}");
                    addr = to.to_owned();
                    self.refresh().await;
                }
                _ => return r,
            }
        }
        panic!("{args:?}: MOVED six times");
    }
}

/// How long after the move's end every key must be served.
const SERVE: Duration = Duration::from_secs(10);

async fn dc_store() -> Arc<dyn MetaStore> {
    let cfg = EtcdConfig::new(vec![var("SPRIG_LIVE_ETCD")]);
    let dc_id = sprig_common::ids::DcId::new(
        std::env::var("SPRIG_LIVE_DC").unwrap_or_else(|_| "dc-a".into()),
    )
    .unwrap();
    Arc::new(EtcdStore::connect(Tier::Dc(dc_id), &cfg).await.unwrap())
}

/// Database 0's shards, from `shards:list`.
async fn db0_shards(tenant: u64) -> Vec<u32> {
    list(tenant).await["objects"]
        .as_array()
        .cloned()
        .unwrap_or_default()
        .into_iter()
        .find(|o| o["redis_db"] == 0)
        .expect("database 0 in shards:list")["map"]
        .as_array()
        .cloned()
        .unwrap_or_default()
        .iter()
        .map(|r| u32::try_from(r["shard"].as_u64().unwrap()).unwrap())
        .collect()
}

/// Which node leads each of `units`, as gateway `n`'s units report says.
async fn leaders(n: u64, units: &[u64]) -> Vec<(u64, Option<u64>)> {
    let (_, rep) = http("GET", &http_addr(n), "/admin/v1/engine/units", None).await;
    let all = rep["units"].as_array().cloned().unwrap_or_default();
    units
        .iter()
        .map(|u| {
            let l = all
                .iter()
                .find(|x| x["unit"].as_u64() == Some(*u))
                .and_then(|x| x["leader"].as_u64());
            (*u, l)
        })
        .collect()
}

/// `args` through the cluster client until it answers without an error,
/// up to `until`; returns the answer (the last error past `until`).
async fn served(cl: &mut Client, args: &[&str], until: Instant) -> Reply {
    loop {
        let r = cl.cmd(args).await;
        match &r {
            Reply::Err(e) if Instant::now() < until => {
                println!("rp: {args:?}: {e}; again");
                tokio::time::sleep(Duration::from_millis(250)).await;
                cl.refresh().await;
            }
            _ => return r,
        }
    }
}

#[tokio::test]
#[ignore = "needs the live stack (see the module's doc)"]
async fn rp_1_a_redis_shard_moved_off_the_tenants_copies_keeps_serving() {
    let env = Env::new().await;
    let tenant = env.tenant_id().await;
    let dc = dc_store().await;
    let (host, port) = var("SPRIG_LIVE_GW1_MYSQL")
        .rsplit_once(':')
        .map(|(h, p)| (h.to_owned(), p.parse().unwrap()))
        .unwrap();
    let mut sql = mysql_async::Conn::new(
        mysql_async::OptsBuilder::default()
            .ip_or_hostname(host)
            .tcp_port(port)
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
    let keys: Vec<String> = (0..240u32).map(|i| format!("p{i}")).collect();
    let mut c = connect(&redis_addr(1), "rp-1").await;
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
    retired(tenant, started["job"].as_u64().unwrap()).await;
    println!("rp: split {started} cut over");
    cluster_mode(&env.tenant, true).await;

    let d = units::read(dc.as_ref(), tenant)
        .await
        .unwrap()
        .expect("a descriptor");
    let spare: Vec<u64> = (1..=NODES).filter(|n| !d.holds(*n)).collect();
    assert!(!spare.is_empty(), "every node holds a copy: {d:?}");
    let m = *d.voters.iter().find(|v| **v != d.home).unwrap();
    let to = spare[0];
    let moved: Vec<u64> = db0_shards(tenant)
        .await
        .iter()
        .map(|&s| sprig_engine::shards::shard_unit(tenant, s).unwrap().0)
        .collect();
    println!(
        "rp: tenant {tenant}: voters {:?}, no copy on {spare:?}; moving units {moved:?} off node {m} to node {to}",
        d.voters
    );
    for &u in &moved {
        let t0 = Instant::now();
        loop {
            match units::start_move_unit(dc.as_ref(), tenant, u, m, to, "test: SE2392").await {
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
    for &u in &moved {
        loop {
            let x = units::read_unit(dc.as_ref(), tenant, u)
                .await
                .unwrap()
                .unwrap();
            if x.moving.is_none() && x.voters.contains(&to) && !x.voters.contains(&m) {
                break;
            }
            assert!(
                t0.elapsed() < Duration::from_secs(180),
                "unit {u} didn't move: {x:?}"
            );
            tokio::time::sleep(Duration::from_millis(500)).await;
        }
    }
    println!("rp: moved in {:?}", t0.elapsed());
    let until = Instant::now() + SERVE;
    tokio::time::sleep(Duration::from_secs(2)).await;
    let led = leaders(to, &moved).await;
    let on_spare = led.iter().filter(|(_, l)| *l == Some(to)).count();
    println!("rp: moved shards' leaders {led:?}: {on_spare} on the spare node {to}");

    // Every gateway answers the same CLUSTER SLOTS.
    let mut maps = Vec::new();
    for n in 1..=NODES {
        let mut g = connect(&redis_addr(n), &format!("rp-slots-{n}")).await;
        maps.push(slot_map(&run(&mut g, &["CLUSTER", "SLOTS"]).await));
    }
    println!("rp: CLUSTER SLOTS at gw1 {:?}", maps[0]);
    let spare_ranges = maps[0].iter().filter(|x| x.2 == redis_addr(to)).count();
    println!(
        "rp: {spare_ranges} of {} ranges named at the spare node",
        maps[0].len()
    );

    // A cluster client reads and writes every key at its slot's node.
    let mut cl = Client {
        conns: BTreeMap::new(),
        map: maps[0].clone(),
        moved: 0,
    };
    let t1 = Instant::now();
    let mut slowest = Duration::ZERO;
    for k in &keys {
        let s0 = Instant::now();
        let r = served(&mut cl, &["GET", k], until).await;
        assert_eq!(r.bulk(), Some(format!("v:{k}")), "GET {k} after the move");
        let r = served(&mut cl, &["SET", k, &format!("w:{k}")], until).await;
        assert_eq!(r, Reply::Ok("OK".into()), "SET {k} after the move");
        slowest = slowest.max(s0.elapsed());
    }
    println!(
        "rp: the cluster client read and wrote {} keys in {:?} (slowest key {slowest:?}, {} MOVED followed)",
        keys.len(),
        t1.elapsed(),
        cl.moved
    );
    // A client logged in at the spare node reads every key there (or is
    // MOVED to its slot's node).
    let mut g = connect(&redis_addr(to), "rp-spare").await;
    let mut here = 0;
    for k in &keys {
        match run(&mut g, &["GET", k]).await {
            Reply::Bulk(Some(v)) => {
                assert_eq!(String::from_utf8_lossy(&v), format!("w:{k}"), "gw{to}: {k}");
                here += 1;
            }
            Reply::Err(e) if e.starts_with("MOVED ") => {}
            other => panic!("gw{to}: GET {k}: {other:?}"),
        }
    }
    println!("rp: the spare node served {here} keys itself");
    for (n, map) in maps.iter().enumerate() {
        assert_eq!(
            map,
            &maps[0],
            "gw{}'s CLUSTER SLOTS differ from gw1's",
            n + 1
        );
    }
    // Every moved shard is led where a copy of the tenant's unit is
    // (SE2392, as queue shards are: SE2390).
    let off: Vec<_> = leaders(to, &moved)
        .await
        .into_iter()
        .filter(|(_, l)| l.is_none_or(|l| !d.holds(l)))
        .collect();
    assert!(
        off.is_empty(),
        "Redis shards led on no node with a copy of the tenant's unit (voters {:?}): {off:?}",
        d.voters
    );
    cluster_mode(&env.tenant, false).await;
}
