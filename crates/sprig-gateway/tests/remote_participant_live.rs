//! The remote participant (N2 M13 step 3, seam S2; SE1621 to SE1626) on
//! three replicated gateways: a table split four ways with its shard leaders
//! spread (S1a) takes transfers between rows of shards led on different
//! gateways. With `replication.remote_participant` on, their locks are taken
//! on the shards' leaders (proxies), each leader prepares its share, and the
//! shards' leaderships stay where they are (SE142 off): no leadership moves
//! during the transfers, every snapshot on every gateway sums to the bank's
//! total, and a row locked by one transaction makes another wait on the
//! shard's leader (1205 after its lock wait).
//!
//! ```sh
//! SPRIGDB_ENGINE_REMOTE_PARTICIPANT=on SPRIGDB_ENGINE_GLOBAL_SNAPSHOT=on \
//!   SPRIGDB_ENGINE_SHARD_LEADERS=spread SPRIG_LIVE_PLACEMENT=on \
//!   SPRIGDB_ENGINE_INSECURE_CLUSTER=true tools/live/stack.sh up 3
//! tools/live/stack.sh tenant live
//! eval "$(tools/live/stack.sh env live | sed 's/^/export /')"
//! cargo test -p sprig-gateway --test remote_participant_live -- --ignored --nocapture
//! ```
//!
//! `deadlocks_across_shard_leaders_end_with_1213`: 20 pairs of transactions
//! lock two accounts in opposite orders through gateways 2 and 3; M14's
//! detector across nodes sees the proxies' waits and one of each pair ends
//! with 1213 well before the 10 s backstop.
//! `transfers_through_kills_of_shard_leaders_stay_whole` (kills gateways):
//! kill -9 of a gateway leading a shard away from the home, then of the home
//! itself, while transfers run on every gateway; once healed the total holds
//! on every gateway.
//!
//! `SPRIG_S2_ROWS` (default 400) accounts of 100 each; `SPRIG_S2_BANK_S`
//! (default 30) seconds of transfers by `SPRIG_S2_WRITERS` (default 4)
//! writers per gateway. The test works in a database of its own (`ns2_db`),
//! dropped at the start.

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::too_many_lines,
    clippy::print_stdout,
    clippy::cast_precision_loss,
    clippy::cast_possible_truncation,
    clippy::cast_sign_loss,
    clippy::cast_possible_wrap,
    clippy::similar_names,
    clippy::many_single_char_names,
    clippy::format_push_string,
    clippy::type_complexity,
    missing_docs
)]

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::{Duration, Instant};

use mysql_async::prelude::Queryable;
use mysql_async::{Conn, OptsBuilder, SslOpts};
use serde_json::{Value, json};
use sprig_meta::{EtcdConfig, EtcdStore, MetaStore, Tier};
use tokio::io::{AsyncReadExt, AsyncWriteExt};

const IGNORE: &str = "live: needs SPRIG_LIVE_ETCD, SPRIG_LIVE_TENANT, SPRIG_LIVE_USER, \
     SPRIG_LIVE_PASSWORD, SPRIG_LIVE_GW1..3_MYSQL/_HTTP; tools/live/README.md";

fn var(k: &str) -> String {
    std::env::var(k).unwrap_or_else(|_| panic!("{k} is not set ({IGNORE})"))
}

fn num(k: &str, d: u64) -> u64 {
    std::env::var(k)
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(d)
}

struct Env {
    global: Arc<dyn MetaStore>,
    dc: Arc<dyn MetaStore>,
    tenant: String,
    user: String,
    password: String,
    gw: BTreeMap<u64, (String, String)>,
    /// Each gateway's MariaDB listener (`SPRIG_LIVE_GW<n>_MARIADB`), when set.
    maria: BTreeMap<u64, String>,
    base: u64,
}

async fn env() -> Env {
    let cfg = EtcdConfig::new(vec![var("SPRIG_LIVE_ETCD")]);
    let dc_id = sprig_common::ids::DcId::new(
        std::env::var("SPRIG_LIVE_DC").unwrap_or_else(|_| "dc-a".into()),
    )
    .unwrap();
    let global: Arc<dyn MetaStore> =
        Arc::new(EtcdStore::connect(Tier::Global, &cfg).await.unwrap());
    let dc: Arc<dyn MetaStore> = Arc::new(EtcdStore::connect(Tier::Dc(dc_id), &cfg).await.unwrap());
    let mut gw = BTreeMap::new();
    let mut maria = BTreeMap::new();
    for n in 1..=3u64 {
        if let Ok(a) = std::env::var(format!("SPRIG_LIVE_GW{n}_MARIADB")) {
            maria.insert(n, a);
        }
        gw.insert(
            n,
            (
                var(&format!("SPRIG_LIVE_GW{n}_MYSQL")),
                var(&format!("SPRIG_LIVE_GW{n}_HTTP")),
            ),
        );
    }
    Env {
        global,
        dc,
        tenant: var("SPRIG_LIVE_TENANT"),
        user: var("SPRIG_LIVE_USER"),
        password: var("SPRIG_LIVE_PASSWORD"),
        gw,
        maria,
        base: num("SPRIG_LIVE_PORT", 45_000),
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
        self.opts_on(n, db, false)
    }

    /// [`Env::opts`] on gateway `n`'s MariaDB listener with `maria` (its
    /// MySQL one when the stack names none).
    fn opts_on(&self, n: u64, db: Option<&str>, maria: bool) -> OptsBuilder {
        let addr = if maria {
            self.maria.get(&n).unwrap_or(&self.gw[&n].0)
        } else {
            &self.gw[&n].0
        };
        let (host, port) = addr.rsplit_once(':').unwrap();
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

    async fn shards(&self, n: u64, action: &str, body: &Value) -> (u16, Value) {
        http_post(
            &self.gw[&n].1,
            &format!("/admin/v1/engine/shards:{action}"),
            body,
        )
        .await
    }

    /// Who leads each of `units` now, by each gateway's own report.
    async fn leaders(&self, units: &BTreeSet<u64>) -> BTreeMap<u64, u64> {
        let mut out = BTreeMap::new();
        for n in 1..=3u64 {
            let v = http_get(&self.gw[&n].1, "/admin/v1/engine/units").await;
            if let Some(a) = v["units"].as_array() {
                for u in a {
                    if let Some(id) = u["unit"].as_u64()
                        && units.contains(&id)
                        && u["leading"].as_bool() == Some(true)
                    {
                        out.insert(id, n);
                    }
                }
            }
        }
        out
    }

    /// The sum of `metric`'s samples whose labels contain `label` on
    /// gateway `n` (0 when absent).
    async fn metric(&self, n: u64, metric: &str, label: &str) -> f64 {
        let addr = format!("127.0.0.1:{}", self.base + 90 + n);
        let text = http_text(&addr, "/metrics").await;
        text.lines()
            .filter(|l| l.starts_with(metric) && l.contains(label))
            .filter_map(|l| l.rsplit_once(' ').and_then(|(_, v)| v.parse::<f64>().ok()))
            .sum()
    }
}

async fn http_text(addr: &str, path: &str) -> String {
    let Ok(mut s) = tokio::net::TcpStream::connect(addr).await else {
        return String::new();
    };
    let req = format!("GET {path} HTTP/1.0\r\nHost: {addr}\r\n\r\n");
    s.write_all(req.as_bytes()).await.unwrap();
    let mut out = Vec::new();
    s.read_to_end(&mut out).await.unwrap();
    let text = String::from_utf8_lossy(&out);
    text.split_once("\r\n\r\n")
        .map_or_else(String::new, |(_, b)| b.to_owned())
}

async fn http_get(addr: &str, path: &str) -> Value {
    serde_json::from_str(&http_text(addr, path).await).unwrap_or(Value::Null)
}

async fn http_post(addr: &str, path: &str, body: &Value) -> (u16, Value) {
    let b = body.to_string();
    let mut s = tokio::net::TcpStream::connect(addr).await.unwrap();
    let req = format!(
        "POST {path} HTTP/1.0\r\nHost: {addr}\r\nContent-Type: application/json\r\n\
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

fn code(e: &mysql_async::Error) -> Option<u16> {
    match e {
        mysql_async::Error::Server(s) => Some(s.code),
        _ => None,
    }
}

fn retryable(e: &mysql_async::Error) -> bool {
    matches!(code(e), Some(39110 | 39502 | 1213 | 1205) | None)
}

/// Runs `q` in order until it commits, retrying retryable refusals and
/// reconnecting after a lost session; returns the retries.
async fn run_retrying(c: &mut Conn, opts: &OptsBuilder, q: &[String]) -> u64 {
    let mut retries = 0;
    loop {
        let mut failed = None;
        for s in q {
            if let Err(e) = c.query_drop(s).await {
                failed = Some(e);
                break;
            }
        }
        let Some(e) = failed else {
            return retries;
        };
        retries += 1;
        assert!(retries < 500, "{q:?}: {e}");
        match code(&e) {
            Some(39110 | 1213 | 1205) => {
                let _ = c.query_drop("ROLLBACK").await;
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
            Some(39502) | None => {
                tokio::time::sleep(Duration::from_millis(50)).await;
                if let Ok(n) = Conn::new(opts.clone()).await {
                    *c = n;
                }
            }
            Some(_) => panic!("{q:?}: {e}"),
        }
    }
}

/// Every account by a scan, plus the newest ten by a reverse scan, read
/// again while refused as retryable.
async fn all_rows(c: &mut Conn, opts: &OptsBuilder) -> BTreeMap<u64, i64> {
    for attempt in 0..100 {
        let r: mysql_async::Result<Vec<(u64, i64)>> = c.query("SELECT id, bal FROM acct").await;
        match r {
            Ok(v) => {
                let top: Vec<(u64, i64)> = c
                    .query("SELECT id, bal FROM acct ORDER BY id DESC LIMIT 10")
                    .await
                    .unwrap();
                let all: BTreeMap<u64, i64> = v.into_iter().collect();
                let want: Vec<(u64, i64)> =
                    all.iter().rev().take(10).map(|(k, v)| (*k, *v)).collect();
                assert_eq!(top, want, "a reverse scan agrees with the scan");
                return all;
            }
            Err(e) if retryable(&e) && attempt < 99 => {
                tokio::time::sleep(Duration::from_millis(100)).await;
                if code(&e).is_none()
                    && let Ok(n) = Conn::new(opts.clone()).await
                {
                    *c = n;
                }
            }
            Err(e) => panic!("reading: {e}"),
        }
    }
    unreachable!()
}

/// The coordinators' participant calls over every gateway.
async fn participant_calls(env: &Env, call: &str, outcome: &str) -> f64 {
    let mut s = 0.0;
    for n in 1..=3 {
        s += env
            .metric(
                n,
                "sprig_unit_peer_participant_total",
                &format!("call=\"{call}\",outcome=\"{outcome}\""),
            )
            .await;
    }
    s
}

/// A transfer between `a` and `b` in one transaction; false when refused
/// as retryable (rolled back).
async fn transfer(c: &mut Conn, a: u64, b: u64, amount: i64) -> mysql_async::Result<()> {
    c.query_drop("BEGIN").await?;
    let r: mysql_async::Result<()> = async {
        let rows: Vec<(u64, i64)> = c
            .query(format!(
                "SELECT id, bal FROM acct WHERE id IN ({a}, {b}) ORDER BY id FOR UPDATE"
            ))
            .await?;
        assert_eq!(rows.len(), 2, "both accounts are there: {rows:?}");
        c.query_drop(format!(
            "UPDATE acct SET bal = bal - {amount} WHERE id = {a}"
        ))
        .await?;
        c.query_drop(format!(
            "UPDATE acct SET bal = bal + {amount} WHERE id = {b}"
        ))
        .await?;
        c.query_drop("COMMIT").await
    }
    .await;
    if r.is_err() {
        let _ = c.query_drop("ROLLBACK").await;
    }
    r
}

/// A bank of `rows` accounts of 100 in `db`, split four ways with the
/// shard leaders spread and settled (at least one led away from the home).
struct Bank {
    env: Arc<Env>,
    home: u64,
    seen: BTreeMap<u64, u64>,
    total: i64,
}

async fn bank(db: &str, rows: u64) -> Bank {
    bank_with(db, rows, 1).await
}

/// [`bank`] with account ids `0, step, 2 * step, ...` (the ids between are
/// free for inserts in every shard).
async fn bank_with(db: &str, rows: u64, step: u64) -> Bank {
    let env = Arc::new(env().await);
    let tenant = env.tenant_id().await;
    let desc = sprig_catalog::units::read(env.dc.as_ref(), tenant)
        .await
        .unwrap()
        .expect("the tenant's unit descriptor");
    let home = desc.home;
    let report = http_get(&env.gw[&home].1, "/admin/v1/engine/units").await;
    assert_eq!(
        report["shard_leaders"], "spread",
        "start the stack with SPRIGDB_ENGINE_SHARD_LEADERS=spread (S1a)"
    );
    println!(
        "tenant {tenant}, home node {home}, voters {:?}, {rows} accounts",
        desc.voters
    );

    let opts = env.opts(1, Some(db));
    let mut c = Conn::new(env.opts(1, None)).await.unwrap();
    c.query_drop(format!("DROP DATABASE IF EXISTS {db}"))
        .await
        .unwrap();
    c.query_drop(format!("CREATE DATABASE {db}")).await.unwrap();
    c.query_drop(format!(
        "CREATE TABLE {db}.acct (id BIGINT NOT NULL PRIMARY KEY, bal BIGINT NOT NULL)"
    ))
    .await
    .unwrap();
    let mut c = Conn::new(opts.clone()).await.unwrap();
    let mut id = 0;
    while id < rows {
        let mut q = String::from("INSERT INTO acct (id, bal) VALUES ");
        for n in 0..200 {
            if id >= rows {
                break;
            }
            if n > 0 {
                q.push(',');
            }
            q.push_str(&format!("({},100)", id * step));
            id += 1;
        }
        run_retrying(&mut c, &opts, &[q]).await;
    }
    let total = rows as i64 * 100;

    let t0 = Instant::now();
    let v = loop {
        let (st, v) = env
            .shards(
                home,
                "split",
                &json!({"tenant": tenant, "object": "largest", "ways": 4}),
            )
            .await;
        if st == 200 {
            break v;
        }
        assert!(t0.elapsed() < Duration::from_secs(60), "split: {st} {v}");
        tokio::time::sleep(Duration::from_millis(500)).await;
    };
    let job = v["job"].as_u64().unwrap();
    let units: BTreeSet<u64> = v["targets"]
        .as_array()
        .unwrap()
        .iter()
        .map(|t| {
            sprig_engine::shards::shard_unit(tenant, t["shard"].as_u64().unwrap() as u32)
                .unwrap()
                .0
        })
        .collect();
    loop {
        let (_, l) = env.shards(home, "list", &json!({"tenant": tenant})).await;
        let done = l["jobs"].as_array().is_some_and(|a| {
            a.iter()
                .any(|j| j["job"].as_u64() == Some(job) && j["phase"] == "retired")
        });
        if done {
            break;
        }
        assert!(t0.elapsed() < Duration::from_secs(600), "job {job}: {l}");
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    let cut = Instant::now();
    let elsewhere = |l: &BTreeMap<u64, u64>| l.values().filter(|n| **n != home).count();
    let mut seen;
    loop {
        seen = env.leaders(&units).await;
        if seen.len() == units.len() && elsewhere(&seen) >= 1 {
            tokio::time::sleep(Duration::from_secs(2)).await;
            if env.leaders(&units).await == seen {
                break;
            }
        }
        assert!(
            cut.elapsed() < Duration::from_secs(90),
            "no shard was led away from the home: {seen:?}"
        );
        tokio::time::sleep(Duration::from_millis(250)).await;
    }
    println!(
        "split into {} shards; leaders {seen:?} ({} away from the home)",
        units.len(),
        elsewhere(&seen)
    );

    Bank {
        env,
        home,
        seen,
        total,
    }
}

/// The bank's sum and row count, read again while refused as retryable.
async fn sum_of(env: &Env, n: u64, db: &str) -> (i64, u64) {
    let opts = env.opts(n, Some(db));
    for i in 0..600 {
        match Conn::new(opts.clone()).await {
            Ok(mut c) => {
                let q = c.query_first::<(i64, u64), _>(
                    "SELECT CAST(SUM(bal) AS SIGNED), COUNT(*) FROM acct",
                );
                match tokio::time::timeout(Duration::from_secs(30), q).await {
                    Ok(Ok(Some(x))) => return x,
                    Ok(Err(e)) if i % 25 == 24 => println!("gateway {n}: the bank's sum: {e}"),
                    Err(_) => println!("gateway {n}: the bank's sum got no answer in 30 s"),
                    _ => {}
                }
            }
            Err(e) if i % 25 == 24 => println!("gateway {n}: no session for the sum: {e}"),
            Err(_) => {}
        }
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    panic!("gateway {n}: the bank can't be read");
}

/// `tools/live/stack.sh <args>` on this stack (the test's environment).
fn stack(args: &[&str]) {
    let sh = concat!(env!("CARGO_MANIFEST_DIR"), "/../../tools/live/stack.sh");
    let out = std::process::Command::new("bash")
        .arg(sh)
        .args(args)
        .output()
        .unwrap();
    assert!(
        out.status.success(),
        "stack.sh {args:?}: {}",
        String::from_utf8_lossy(&out.stderr)
    );
}

/// Two transactions lock `a` and `b` in opposite orders (through gateways
/// 2 and 3): one of them ends with 1213. Returns which ended, and when.
async fn crossed(env: &Env, db: &str, a: u64, b: u64) -> (Option<u16>, Option<u16>, Duration) {
    let mut c1 = Conn::new(env.opts(2, Some(db))).await.unwrap();
    let mut c2 = Conn::new(env.opts(3, Some(db))).await.unwrap();
    for c in [&mut c1, &mut c2] {
        c.query_drop("SET SESSION innodb_lock_wait_timeout = 30")
            .await
            .unwrap();
        c.query_drop("BEGIN").await.unwrap();
    }
    let lock = |id: u64| format!("SELECT bal FROM acct WHERE id = {id} FOR UPDATE");
    let r1: mysql_async::Result<Option<i64>> = c1.query_first(lock(a)).await;
    let r2: mysql_async::Result<Option<i64>> = c2.query_first(lock(b)).await;
    if r1.is_err() || r2.is_err() {
        let _ = c1.query_drop("ROLLBACK").await;
        let _ = c2.query_drop("ROLLBACK").await;
        return (
            r1.err().and_then(|e| code(&e)),
            r2.err().and_then(|e| code(&e)),
            Duration::ZERO,
        );
    }
    let t0 = Instant::now();
    let (x1, x2) = tokio::join!(
        async {
            let r: mysql_async::Result<Option<i64>> = c1.query_first(lock(b)).await;
            let code1 = r.err().and_then(|e| code(&e));
            let _ = c1
                .query_drop(if code1.is_none() {
                    "COMMIT"
                } else {
                    "ROLLBACK"
                })
                .await;
            (code1, t0.elapsed())
        },
        async {
            tokio::time::sleep(Duration::from_millis(20)).await;
            let r: mysql_async::Result<Option<i64>> = c2.query_first(lock(a)).await;
            let code2 = r.err().and_then(|e| code(&e));
            let _ = c2
                .query_drop(if code2.is_none() {
                    "COMMIT"
                } else {
                    "ROLLBACK"
                })
                .await;
            (code2, t0.elapsed())
        }
    );
    let failed_at = if x1.0.is_some() { x1.1 } else { x2.1 };
    (x1.0, x2.0, failed_at)
}

#[tokio::test]
#[ignore = "live: tools/live/stack.sh up 3 with placement on, SPRIGDB_ENGINE_SHARD_LEADERS=spread, SPRIGDB_ENGINE_GLOBAL_SNAPSHOT=on and SPRIGDB_ENGINE_REMOTE_PARTICIPANT=on"]
async fn deadlocks_across_shard_leaders_end_with_1213() {
    // M14's detector across nodes sees the proxies' waits (SE1631,
    // SE1621): a cycle through two shards led on two gateways is broken
    // with 1213 well before the 10 s backstop (1205).
    let rows = 64;
    let b = bank("ns2_dl", rows).await;
    let mut slow = Vec::new();
    let mut slowest = Duration::ZERO;
    let mut ends = BTreeMap::new();
    for i in 0..20u64 {
        let (x, y) = (i * 3 % rows, (i * 7 + 11) % rows);
        if x == y {
            continue;
        }
        let (c1, c2, at) = crossed(&b.env, "ns2_dl", x, y).await;
        let key = format!("{c1:?}/{c2:?}");
        *ends.entry(key).or_insert(0u32) += 1;
        assert!(
            matches!((c1, c2), (Some(1213), None) | (None, Some(1213))),
            "accounts {x} and {y}: one transaction must end with 1213, the other commit: {c1:?} {c2:?}"
        );
        slowest = slowest.max(at);
        if at > Duration::from_secs(3) {
            slow.push((x, y, at));
        }
    }
    println!("cycles: {ends:?}; slowest {slowest:?}; slower than 3 s: {slow:?}");
    assert!(
        slow.is_empty(),
        "cycles broken by the backstop, not the detector: {slow:?}"
    );
    let (sum, n) = sum_of(&b.env, 1, "ns2_dl").await;
    assert_eq!((sum, n), (b.total, rows));
}

#[tokio::test]
#[ignore = "live: a 3-gateway stack this test may kill -9 (tools/live/stack.sh up 3) with placement on, SPRIGDB_ENGINE_SHARD_LEADERS=spread, SPRIGDB_ENGINE_GLOBAL_SNAPSHOT=on and SPRIGDB_ENGINE_REMOTE_PARTICIPANT=on"]
async fn transfers_through_kills_of_shard_leaders_stay_whole() {
    // Kill -9 a gateway leading a shard away from the home, then the home
    // (the coordinator) itself, while transfers run on every gateway:
    // proxies lose their locks (1213), prepared shares follow the anchor,
    // and once healed the bank's total holds on every gateway.
    // Every wait is bounded: a transfer without an answer in STUCK is a
    // finding (named here), not a hang of the test.
    const STUCK: Duration = Duration::from_secs(60);
    const LONG: Duration = Duration::from_secs(600);
    let rows = num("SPRIG_S2_ROWS", 400);
    let b = bank("ns2_kill", rows).await;
    let away = *b
        .seen
        .values()
        .find(|n| **n != b.home)
        .expect("a shard led away from the home");
    let stop = Arc::new(AtomicBool::new(false));
    let done = Arc::new(AtomicU64::new(0));
    let failed = Arc::new(AtomicU64::new(0));
    let stuck = Arc::new(std::sync::Mutex::new(Vec::<String>::new()));
    let t0 = Instant::now();
    let mut tasks = Vec::new();
    for n in 1..=3u64 {
        for w in 0..3u64 {
            let env = Arc::clone(&b.env);
            let (stop, done, failed) = (Arc::clone(&stop), Arc::clone(&done), Arc::clone(&failed));
            let stuck = Arc::clone(&stuck);
            tasks.push(tokio::spawn(async move {
                let opts = env.opts(n, Some("ns2_kill"));
                let mut c: Option<Conn> = None;
                let mut x: u64 = 0x2545_F491_4F6C_DD1D ^ (n << 32) ^ w;
                let phase = std::sync::atomic::AtomicU8::new(0);
                while !stop.load(Ordering::Relaxed) {
                    let Some(conn) = c.as_mut() else {
                        c = tokio::time::timeout(Duration::from_secs(10), Conn::new(opts.clone()))
                            .await
                            .ok()
                            .and_then(Result::ok);
                        if c.is_none() {
                            tokio::time::sleep(Duration::from_millis(200)).await;
                        }
                        continue;
                    };
                    x ^= x << 13;
                    x ^= x >> 7;
                    x ^= x << 17;
                    let a = x % rows;
                    let bb = (a + 1 + (x >> 20) % (rows - 1)) % rows;
                    let at = t0.elapsed();
                    let answer = {
                    let fut = transfer_in(conn, a, bb, 1, &phase);
                    tokio::pin!(fut);
                    let mut answer = tokio::time::timeout(STUCK, &mut fut).await;
                    if answer.is_err() {
                        // No answer in STUCK: say what the gateways' sessions
                        // are doing, then wait up to LONG in all for the
                        // answer (a lock wait can be 50 s plus the call's 10).
                        let p = ["BEGIN", "SELECT FOR UPDATE", "UPDATE a", "UPDATE b", "COMMIT"]
                            [usize::from(phase.load(Ordering::Relaxed)).min(4)];
                        println!(
                            "SLOW: gw{n} writer {w}: transfer {a} -> {bb} started at {at:?}: no answer to {p} in {STUCK:?}"
                        );
                        for g in 1..=3u64 {
                            println!("SLOW: gw{g} sessions: {}", sessions(&env, g).await);
                        }
                        answer = tokio::time::timeout(LONG.saturating_sub(STUCK), &mut fut).await;
                        let m = match &answer {
                            Ok(r) => format!(
                                "SLOW: gw{n} writer {w}: transfer {a} -> {bb} started at {at:?} answered {r:?} after {:?}",
                                t0.elapsed().saturating_sub(at)
                            ),
                            Err(_) => format!(
                                "STUCK: gw{n} writer {w}: transfer {a} -> {bb} started at {at:?} got no answer to {p} in {LONG:?}"
                            ),
                        };
                        println!("{m}");
                        if answer.is_err() || t0.elapsed().saturating_sub(at) > STUCK * 2 {
                            stuck.lock().unwrap().push(m);
                        }
                    }
                    answer
                    };
                    match answer {
                        Ok(Ok(())) => {
                            done.fetch_add(1, Ordering::Relaxed);
                        }
                        Ok(Err(e)) => {
                            failed.fetch_add(1, Ordering::Relaxed);
                            if code(&e).is_none() || code(&e) == Some(39502) {
                                c = None;
                            }
                            tokio::time::sleep(Duration::from_millis(50)).await;
                        }
                        Err(_) => {
                            failed.fetch_add(1, Ordering::Relaxed);
                            c = None;
                        }
                    }
                }
            }));
        }
    }
    tokio::time::sleep(Duration::from_secs(8)).await;
    println!(
        "kill -9 gw{away} (leads a shard away from the home gw{})",
        b.home
    );
    stack(&["kill", &format!("gw{away}")]);
    tokio::time::sleep(Duration::from_secs(8)).await;
    stack(&["start", &format!("gw{away}")]);
    tokio::time::sleep(Duration::from_secs(15)).await;
    println!(
        "kill -9 gw{} (the home, coordinating the transfers)",
        b.home
    );
    stack(&["kill", &format!("gw{}", b.home)]);
    tokio::time::sleep(Duration::from_secs(8)).await;
    stack(&["start", &format!("gw{}", b.home)]);
    tokio::time::sleep(Duration::from_secs(15)).await;
    stop.store(true, Ordering::Relaxed);
    for t in tasks {
        assert!(
            tokio::time::timeout(LONG + STUCK, t).await.is_ok(),
            "a writer didn't stop in {:?}",
            LONG + STUCK
        );
    }
    println!(
        "{} transfers committed, {} refused or lost",
        done.load(Ordering::Relaxed),
        failed.load(Ordering::Relaxed)
    );
    assert!(done.load(Ordering::Relaxed) > 0);
    // Every commit is whole: the total holds on every gateway once the
    // prepared shares left by the kills are finished.
    let mut sums = Vec::new();
    for n in 1..=3u64 {
        let got = tokio::time::timeout(Duration::from_secs(180), sum_of(&b.env, n, "ns2_kill"))
            .await
            .unwrap_or_else(|_| panic!("gateway {n}: no total in 180 s"));
        println!(
            "gateway {n} after the kills: total {}, rows {}",
            got.0, got.1
        );
        sums.push((n, got));
    }
    let stuck = stuck.lock().unwrap().clone();
    for (n, got) in sums {
        assert_eq!(got, (b.total, rows), "gateway {n} after the kills");
    }
    assert!(stuck.is_empty(), "transfers without an answer: {stuck:#?}");
}

/// Gateway `n`'s sessions (`SHOW FULL PROCESSLIST`), for a report.
async fn sessions(env: &Env, n: u64) -> String {
    let r = tokio::time::timeout(Duration::from_secs(10), async {
        let mut c = Conn::new(env.opts(n, None)).await?;
        c.query::<mysql_async::Row, _>("SHOW FULL PROCESSLIST")
            .await
    })
    .await;
    match r {
        Ok(Ok(rows)) => rows
            .into_iter()
            .map(|r| {
                (0..r.len())
                    .map(|i| format!("{:?}", r.as_ref(i)))
                    .collect::<Vec<_>>()
                    .join(" ")
            })
            .filter(|l| !l.contains("PROCESSLIST"))
            .collect::<Vec<_>>()
            .join(" | "),
        Ok(Err(e)) => format!("error {e}"),
        Err(_) => "no answer in 10 s".into(),
    }
}

/// [`transfer`], noting in `phase` the statement it waits on (0 BEGIN,
/// 1 SELECT FOR UPDATE, 2 and 3 the updates, 4 COMMIT).
async fn transfer_in(
    c: &mut Conn,
    a: u64,
    b: u64,
    amount: i64,
    phase: &std::sync::atomic::AtomicU8,
) -> mysql_async::Result<()> {
    phase.store(0, Ordering::Relaxed);
    c.query_drop("BEGIN").await?;
    let r: mysql_async::Result<()> = async {
        phase.store(1, Ordering::Relaxed);
        let rows: Vec<(u64, i64)> = c
            .query(format!(
                "SELECT id, bal FROM acct WHERE id IN ({a}, {b}) ORDER BY id FOR UPDATE"
            ))
            .await?;
        assert_eq!(rows.len(), 2, "both accounts are there: {rows:?}");
        phase.store(2, Ordering::Relaxed);
        c.query_drop(format!(
            "UPDATE acct SET bal = bal - {amount} WHERE id = {a}"
        ))
        .await?;
        phase.store(3, Ordering::Relaxed);
        c.query_drop(format!(
            "UPDATE acct SET bal = bal + {amount} WHERE id = {b}"
        ))
        .await?;
        phase.store(4, Ordering::Relaxed);
        c.query_drop("COMMIT").await
    }
    .await;
    if r.is_err() {
        let _ = c.query_drop("ROLLBACK").await;
    }
    r
}

#[tokio::test]
#[ignore = "live: tools/live/stack.sh up 3 with placement on, SPRIGDB_ENGINE_SHARD_LEADERS=spread, SPRIGDB_ENGINE_GLOBAL_SNAPSHOT=on and SPRIGDB_ENGINE_REMOTE_PARTICIPANT=on"]
async fn transfers_across_shards_led_elsewhere_keep_their_leaders() {
    let env = Arc::new(env().await);
    let tenant = env.tenant_id().await;
    let desc = sprig_catalog::units::read(env.dc.as_ref(), tenant)
        .await
        .unwrap()
        .expect("the tenant's unit descriptor");
    let home = desc.home;
    let rows = num("SPRIG_S2_ROWS", 400);
    let bank_s = num("SPRIG_S2_BANK_S", 30);
    let writers = num("SPRIG_S2_WRITERS", 4);
    let report = http_get(&env.gw[&home].1, "/admin/v1/engine/units").await;
    assert_eq!(
        report["shard_leaders"], "spread",
        "start the stack with SPRIGDB_ENGINE_SHARD_LEADERS=spread (S1a)"
    );
    println!(
        "tenant {tenant}, home node {home}, voters {:?}, {rows} accounts",
        desc.voters
    );

    let opts = env.opts(1, Some("ns2_db"));
    let mut c = Conn::new(env.opts(1, None)).await.unwrap();
    c.query_drop("DROP DATABASE IF EXISTS ns2_db")
        .await
        .unwrap();
    c.query_drop("CREATE DATABASE ns2_db").await.unwrap();
    c.query_drop("CREATE TABLE ns2_db.acct (id BIGINT NOT NULL PRIMARY KEY, bal BIGINT NOT NULL)")
        .await
        .unwrap();
    let mut c = Conn::new(opts.clone()).await.unwrap();
    let mut id = 0;
    while id < rows {
        let mut q = String::from("INSERT INTO acct (id, bal) VALUES ");
        for n in 0..200 {
            if id >= rows {
                break;
            }
            if n > 0 {
                q.push(',');
            }
            q.push_str(&format!("({id},100)"));
            id += 1;
        }
        run_retrying(&mut c, &opts, &[q]).await;
    }
    let total = rows as i64 * 100;

    let t0 = Instant::now();
    let v = loop {
        let (st, v) = env
            .shards(
                home,
                "split",
                &json!({"tenant": tenant, "object": "largest", "ways": 4}),
            )
            .await;
        if st == 200 {
            break v;
        }
        assert!(t0.elapsed() < Duration::from_secs(60), "split: {st} {v}");
        tokio::time::sleep(Duration::from_millis(500)).await;
    };
    let job = v["job"].as_u64().unwrap();
    let units: BTreeSet<u64> = v["targets"]
        .as_array()
        .unwrap()
        .iter()
        .map(|t| {
            sprig_engine::shards::shard_unit(tenant, t["shard"].as_u64().unwrap() as u32)
                .unwrap()
                .0
        })
        .collect();
    loop {
        let (_, l) = env.shards(home, "list", &json!({"tenant": tenant})).await;
        let done = l["jobs"].as_array().is_some_and(|a| {
            a.iter()
                .any(|j| j["job"].as_u64() == Some(job) && j["phase"] == "retired")
        });
        if done {
            break;
        }
        assert!(t0.elapsed() < Duration::from_secs(600), "job {job}: {l}");
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    let cut = Instant::now();
    let elsewhere = |l: &BTreeMap<u64, u64>| l.values().filter(|n| **n != home).count();
    let mut seen;
    loop {
        seen = env.leaders(&units).await;
        if seen.len() == units.len() && elsewhere(&seen) >= 1 {
            tokio::time::sleep(Duration::from_secs(2)).await;
            if env.leaders(&units).await == seen {
                break;
            }
        }
        assert!(
            cut.elapsed() < Duration::from_secs(90),
            "no shard was led away from the home: {seen:?}"
        );
        tokio::time::sleep(Duration::from_millis(250)).await;
    }
    println!(
        "split into {} shards; leaders {seen:?} ({} away from the home)",
        units.len(),
        elsewhere(&seen)
    );

    // 1. A lock held through one gateway makes a writer through another
    // wait on the shard's leader, and go through once it is released.
    let mut held = Conn::new(env.opts(2, Some("ns2_db"))).await.unwrap();
    let mut waiter = Conn::new(env.opts(3, Some("ns2_db"))).await.unwrap();
    let probe = (0..rows).rev().find(|_| true).unwrap();
    run_retrying(
        &mut held,
        &env.opts(2, Some("ns2_db")),
        &["BEGIN".to_owned()],
    )
    .await;
    let mut got = None;
    for _ in 0..100 {
        let r: mysql_async::Result<Option<i64>> = held
            .query_first(format!(
                "SELECT bal FROM acct WHERE id = {probe} FOR UPDATE"
            ))
            .await;
        match r {
            Ok(v) => {
                got = v;
                break;
            }
            Err(e) if retryable(&e) => {
                let _ = held.query_drop("ROLLBACK").await;
                held.query_drop("BEGIN").await.unwrap();
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
            Err(e) => panic!("holder: {e}"),
        }
    }
    assert_eq!(got, Some(100), "the holder locked account {probe}");
    waiter
        .query_drop("SET SESSION innodb_lock_wait_timeout = 1")
        .await
        .unwrap();
    waiter.query_drop("BEGIN").await.unwrap();
    let w0 = Instant::now();
    let r: mysql_async::Result<Option<i64>> = waiter
        .query_first(format!(
            "SELECT bal FROM acct WHERE id = {probe} FOR UPDATE"
        ))
        .await;
    let waited = w0.elapsed();
    match r {
        Err(e) => assert_eq!(code(&e), Some(1205), "the waiter's error: {e}"),
        Ok(v) => panic!("the waiter got the row while it was locked: {v:?}"),
    }
    assert!(waited >= Duration::from_millis(800), "it waited {waited:?}");
    let _ = waiter.query_drop("ROLLBACK").await;
    held.query_drop("COMMIT").await.unwrap();
    println!("a lock across gateways: 1205 after {waited:?}");

    // 2. Transfers on every gateway while readers sum the bank.
    let prepared0 = participant_calls(&env, "prepare", "ok").await;
    let stop = Arc::new(AtomicBool::new(false));
    let done = Arc::new(AtomicU64::new(0));
    let retried = Arc::new(AtomicU64::new(0));
    let snapshots = Arc::new(AtomicU64::new(0));
    let mut tasks = Vec::new();
    for n in 1..=3u64 {
        for w in 0..writers {
            let env = Arc::clone(&env);
            let stop = Arc::clone(&stop);
            let done = Arc::clone(&done);
            let retried = Arc::clone(&retried);
            tasks.push(tokio::spawn(async move {
                let opts = env.opts(n, Some("ns2_db"));
                let mut c = Conn::new(opts.clone()).await.unwrap();
                let mut x: u64 = 0x9E37_79B9_7F4A_7C15 ^ (n << 32) ^ w;
                let mut next = move || {
                    x ^= x << 13;
                    x ^= x >> 7;
                    x ^= x << 17;
                    x
                };
                while !stop.load(Ordering::Relaxed) {
                    let a = next() % rows;
                    let b = (a + 1 + next() % (rows - 1)) % rows;
                    let amount = (next() % 50) as i64 + 1;
                    match transfer(&mut c, a, b, amount).await {
                        Ok(()) => {
                            done.fetch_add(1, Ordering::Relaxed);
                        }
                        Err(e) if retryable(&e) => {
                            retried.fetch_add(1, Ordering::Relaxed);
                            tokio::time::sleep(Duration::from_millis(10)).await;
                            if matches!(code(&e), None | Some(39502))
                                && let Ok(x) = Conn::new(opts.clone()).await
                            {
                                c = x;
                            }
                        }
                        Err(e) => panic!("gateway {n} writer {w}: {e}"),
                    }
                }
            }));
        }
        let env = Arc::clone(&env);
        let stop = Arc::clone(&stop);
        let snapshots = Arc::clone(&snapshots);
        tasks.push(tokio::spawn(async move {
            let opts = env.opts(n, Some("ns2_db"));
            let mut c = Conn::new(opts.clone()).await.unwrap();
            while !stop.load(Ordering::Relaxed) {
                let r: mysql_async::Result<(Option<i64>, Option<u64>)> = async {
                    c.query_drop("START TRANSACTION WITH CONSISTENT SNAPSHOT").await?;
                    let s: Option<i64> = c.query_first("SELECT SUM(bal) FROM acct").await?;
                    let k: Option<u64> = c.query_first("SELECT COUNT(*) FROM acct").await?;
                    c.query_drop("COMMIT").await?;
                    Ok((s, k))
                }
                .await;
                match r {
                    Ok((s, k)) => {
                        assert!(
                            s == Some(total) && k == Some(rows),
                            "gateway {n}: a snapshot summed {s:?} over {k:?} rows (want {total} / {rows})"
                        );
                        snapshots.fetch_add(1, Ordering::Relaxed);
                    }
                    Err(e) if retryable(&e) => {
                        let _ = c.query_drop("ROLLBACK").await;
                        tokio::time::sleep(Duration::from_millis(50)).await;
                        if matches!(code(&e), None | Some(39502))
                            && let Ok(x) = Conn::new(opts.clone()).await
                        {
                            c = x;
                        }
                    }
                    Err(e) => panic!("gateway {n} reader: {e}"),
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        }));
    }
    tokio::time::sleep(Duration::from_secs(bank_s)).await;
    stop.store(true, Ordering::Relaxed);
    for t in tasks {
        t.await.unwrap();
    }
    let prepared = participant_calls(&env, "prepare", "ok").await - prepared0;
    let after = env.leaders(&units).await;
    let all = all_rows(&mut c, &opts).await;
    let sum: i64 = all.values().sum();
    println!(
        "{} transfers committed ({} retried) in {bank_s} s, {} snapshots checked, \
         {prepared} remote prepares; leaders before {seen:?} after {after:?}",
        done.load(Ordering::Relaxed),
        retried.load(Ordering::Relaxed),
        snapshots.load(Ordering::Relaxed)
    );
    assert_eq!(sum, total, "the bank's total after the transfers");
    assert_eq!(all.len() as u64, rows);
    assert!(done.load(Ordering::Relaxed) > 0, "no transfer committed");
    assert!(
        prepared > 0.0,
        "no commit prepared a share on another gateway"
    );
    assert_eq!(
        after, seen,
        "a shard's leadership moved during the transfers (SE142 should be off)"
    );
}

/// Hand-offs of MySQL and MariaDB logins counted over every gateway.
async fn handoffs(env: &Env) -> f64 {
    let mut s = 0.0;
    for n in 1..=3 {
        for p in ["mysql", "mariadb"] {
            s += env
                .metric(
                    n,
                    "sprig_node_forwarded_connections_total",
                    &format!("protocol=\"{p}\""),
                )
                .await;
        }
    }
    s
}

/// One `INSERT` (of `k`, and with `three` the next two) into `table` by
/// gateway `n`: the first id given, or the error.
async fn insert_ids(
    c: &mut Conn,
    table: &str,
    n: u64,
    k: u64,
    three: bool,
) -> mysql_async::Result<u64> {
    let q = if three {
        format!(
            "INSERT INTO {table} (gw, k) VALUES ({n}, {k}), ({n}, {}), ({n}, {})",
            k + 1,
            k + 2
        )
    } else {
        format!("INSERT INTO {table} (gw, k) VALUES ({n}, {k})")
    };
    c.query_drop(q).await?;
    Ok(c.last_insert_id().unwrap_or(0))
}

/// Sessions of a sharded tenant on several nodes (N2 M13 step 4, N2P-10,
/// SE1628 and SE1629): with `replication.sessions_anywhere` on, a login
/// stays on the gateway it reached (no hand-off), which coordinates its
/// transactions: transfers on every gateway (a gateway leading none of a
/// transfer's shards has the busiest one's leader commit it), `CREATE TABLE`
/// through a gateway that doesn't lead the tenant's unit, `AUTO_INCREMENT`
/// inserts from every gateway into a table presplit four ways and into an
/// unsplit one (ids unique, increasing on each gateway), and `KILL QUERY`
/// of a lock wait on another gateway. Leaderships stay where they are.
#[tokio::test]
#[ignore = "live: tools/live/stack.sh up 3 with placement on, SPRIGDB_ENGINE_SHARD_LEADERS=spread, SPRIGDB_ENGINE_GLOBAL_SNAPSHOT=on, SPRIGDB_ENGINE_REMOTE_PARTICIPANT=on and SPRIGDB_ENGINE_SESSIONS_ANYWHERE=on"]
async fn sessions_on_every_gateway_coordinate_their_own_transactions() {
    let db = "nsa_db";
    let rows = num("SPRIG_S2_ROWS", 400);
    let bank_s = num("SPRIG_S2_BANK_S", 30);
    let writers = num("SPRIG_S2_WRITERS", 4);
    let Bank {
        env, home, total, ..
    } = bank(db, rows).await;
    let tenant = env.tenant_id().await;
    let tunit = sprig_engine::Engine::unit_of_tenant(tenant).0;
    let mut watch: BTreeSet<u64> = BTreeSet::new();
    watch.insert(tunit);
    for s in 0..64u32 {
        if let Some(u) = sprig_engine::shards::shard_unit(tenant, s) {
            watch.insert(u.0);
        }
    }

    // 1. DDL through a gateway that doesn't lead the tenant's unit.
    let lead = env.leaders(&watch).await;
    let other = (1..=3u64).find(|n| lead.get(&tunit) != Some(n)).unwrap();
    println!("home {home}; leaders {lead:?}; DDL through gateway {other}");
    let handed0 = handoffs(&env).await;
    let opts = env.opts(other, Some(db));
    let mut c = Conn::new(opts.clone()).await.unwrap();
    run_retrying(
        &mut c,
        &opts,
        &[
            "CREATE TABLE IF NOT EXISTS ev (id BIGINT NOT NULL AUTO_INCREMENT PRIMARY KEY, \
             gw INT NOT NULL, k INT NOT NULL) SHARDS = 4"
                .to_owned(),
            "CREATE TABLE IF NOT EXISTS plain (id INT NOT NULL AUTO_INCREMENT PRIMARY KEY, \
             gw INT NOT NULL, k INT NOT NULL)"
                .to_owned(),
        ],
    )
    .await;
    // Let the presplit settle, then take the leaders every phase must keep.
    tokio::time::sleep(Duration::from_secs(3)).await;
    let seen = env.leaders(&watch).await;
    let spread: BTreeSet<u64> = seen.values().copied().collect();
    println!(
        "leaders after the DDL {seen:?} (on {} gateways)",
        spread.len()
    );
    assert!(
        spread.len() > 1,
        "the tenant's units are all led on one gateway"
    );

    // 2. KILL QUERY of a lock wait on another gateway.
    let probe = rows - 1;
    let gws: Vec<u64> = (1..=3).collect();
    let (h, w, k) = (gws[0], gws[1], gws[2]);
    let mut held = Conn::new(env.opts(h, Some(db))).await.unwrap();
    let mut waiter = Conn::new(env.opts(w, Some(db))).await.unwrap();
    let mut killer = Conn::new(env.opts(k, Some(db))).await.unwrap();
    let mut locked = false;
    for _ in 0..100 {
        let _ = held.query_drop("BEGIN").await;
        let r: mysql_async::Result<Option<i64>> = held
            .query_first(format!(
                "SELECT bal FROM acct WHERE id = {probe} FOR UPDATE"
            ))
            .await;
        match r {
            Ok(_) => {
                locked = true;
                break;
            }
            Err(e) if retryable(&e) => {
                let _ = held.query_drop("ROLLBACK").await;
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
            Err(e) => panic!("holder: {e}"),
        }
    }
    assert!(locked, "the holder never locked account {probe}");
    let wid: u64 = waiter
        .query_first("SELECT CONNECTION_ID()")
        .await
        .unwrap()
        .unwrap();
    waiter
        .query_drop("SET SESSION innodb_lock_wait_timeout = 30")
        .await
        .unwrap();
    waiter.query_drop("BEGIN").await.unwrap();
    let w0 = Instant::now();
    let (r, ()) = tokio::join!(
        waiter.query_first::<Option<i64>, _>(format!(
            "SELECT bal FROM acct WHERE id = {probe} FOR UPDATE"
        )),
        async {
            tokio::time::sleep(Duration::from_millis(700)).await;
            killer
                .query_drop(format!("KILL QUERY {wid}"))
                .await
                .unwrap();
        }
    );
    let waited = w0.elapsed();
    match r {
        Err(e) => assert_eq!(code(&e), Some(1317), "the waiter's error: {e}"),
        Ok(v) => panic!("the waiter got the row while it was locked: {v:?}"),
    }
    assert!(waited < Duration::from_secs(10), "the kill took {waited:?}");
    let _ = waiter.query_drop("ROLLBACK").await;
    held.query_drop("COMMIT").await.unwrap();
    println!("KILL QUERY through gateway {k} of a wait on gateway {w}: 1317 after {waited:?}");

    // 3. Transfers, snapshots and AUTO_INCREMENT inserts on every gateway.
    let prepared0 = participant_calls(&env, "prepare", "ok").await;
    let commits0 = participant_calls(&env, "commit", "ok").await;
    let stop = Arc::new(AtomicBool::new(false));
    let done = Arc::new(AtomicU64::new(0));
    let retried = Arc::new(AtomicU64::new(0));
    let snapshots = Arc::new(AtomicU64::new(0));
    let inserted = Arc::new(AtomicU64::new(0));
    let mut tasks = Vec::new();
    for n in 1..=3u64 {
        for w in 0..writers {
            let env = Arc::clone(&env);
            let (stop, done, retried) =
                (Arc::clone(&stop), Arc::clone(&done), Arc::clone(&retried));
            tasks.push(tokio::spawn(async move {
                let opts = env.opts(n, Some(db));
                let mut c = Conn::new(opts.clone()).await.unwrap();
                let mut x: u64 = 0x9E37_79B9_7F4A_7C15 ^ (n << 32) ^ w;
                let mut next = move || {
                    x ^= x << 13;
                    x ^= x >> 7;
                    x ^= x << 17;
                    x
                };
                while !stop.load(Ordering::Relaxed) {
                    let a = next() % rows;
                    let b = (a + 1 + next() % (rows - 1)) % rows;
                    let amount = (next() % 50) as i64 + 1;
                    match transfer(&mut c, a, b, amount).await {
                        Ok(()) => {
                            done.fetch_add(1, Ordering::Relaxed);
                        }
                        Err(e) if retryable(&e) => {
                            retried.fetch_add(1, Ordering::Relaxed);
                            tokio::time::sleep(Duration::from_millis(10)).await;
                            if matches!(code(&e), None | Some(39502))
                                && let Ok(x) = Conn::new(opts.clone()).await
                            {
                                c = x;
                            }
                        }
                        Err(e) => panic!("gateway {n} writer {w}: {e}"),
                    }
                }
            }));
        }
        for table in ["ev", "plain"] {
            let env = Arc::clone(&env);
            let (stop, inserted) = (Arc::clone(&stop), Arc::clone(&inserted));
            tasks.push(tokio::spawn(async move {
                let opts = env.opts(n, Some(db));
                let mut c = Conn::new(opts.clone()).await.unwrap();
                let (mut k, mut last) = (0u64, 0u64);
                while !stop.load(Ordering::Relaxed) {
                    let three = k % 10 == 9;
                    match insert_ids(&mut c, table, n, k, three).await {
                        Ok(id) => {
                            assert!(
                                id > last,
                                "gateway {n} {table}: id {id} after {last} (ids increase on a gateway)"
                            );
                            last = id + if three { 2 } else { 0 };
                            inserted.fetch_add(if three { 3 } else { 1 }, Ordering::Relaxed);
                        }
                        Err(e) if retryable(&e) => {
                            tokio::time::sleep(Duration::from_millis(10)).await;
                            if matches!(code(&e), None | Some(39502))
                                && let Ok(x) = Conn::new(opts.clone()).await
                            {
                                c = x;
                            }
                        }
                        Err(e) => panic!("gateway {n} {table}: {e}"),
                    }
                    k += if three { 3 } else { 1 };
                }
            }));
        }
        let env = Arc::clone(&env);
        let (stop, snapshots) = (Arc::clone(&stop), Arc::clone(&snapshots));
        tasks.push(tokio::spawn(async move {
            let opts = env.opts(n, Some(db));
            let mut c = Conn::new(opts.clone()).await.unwrap();
            while !stop.load(Ordering::Relaxed) {
                let r: mysql_async::Result<(Option<i64>, Option<u64>)> = async {
                    c.query_drop("START TRANSACTION WITH CONSISTENT SNAPSHOT").await?;
                    let s: Option<i64> = c.query_first("SELECT SUM(bal) FROM acct").await?;
                    let k: Option<u64> = c.query_first("SELECT COUNT(*) FROM acct").await?;
                    c.query_drop("COMMIT").await?;
                    Ok((s, k))
                }
                .await;
                match r {
                    Ok((s, k)) => {
                        assert!(
                            s == Some(total) && k == Some(rows),
                            "gateway {n}: a snapshot summed {s:?} over {k:?} rows (want {total} / {rows})"
                        );
                        snapshots.fetch_add(1, Ordering::Relaxed);
                    }
                    Err(e) if retryable(&e) => {
                        let _ = c.query_drop("ROLLBACK").await;
                        tokio::time::sleep(Duration::from_millis(50)).await;
                        if matches!(code(&e), None | Some(39502))
                            && let Ok(x) = Conn::new(opts.clone()).await
                        {
                            c = x;
                        }
                    }
                    Err(e) => panic!("gateway {n} reader: {e}"),
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        }));
    }
    tokio::time::sleep(Duration::from_secs(bank_s)).await;
    stop.store(true, Ordering::Relaxed);
    for t in tasks {
        t.await.unwrap();
    }
    let prepared = participant_calls(&env, "prepare", "ok").await - prepared0;
    let delegated = participant_calls(&env, "commit", "ok").await - commits0;
    let handed = handoffs(&env).await - handed0;
    let after = env.leaders(&watch).await;
    for n in 1..=3u64 {
        let (sum, count) = sum_of(&env, n, db).await;
        assert_eq!((sum, count), (total, rows), "gateway {n}: the bank");
    }
    let opts = env.opts(1, Some(db));
    let mut c = Conn::new(opts.clone()).await.unwrap();
    let mut ids_total = 0;
    for table in ["ev", "plain"] {
        let (all, distinct): (u64, u64) = c
            .query_first(format!("SELECT COUNT(*), COUNT(DISTINCT id) FROM {table}"))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(all, distinct, "{table}: an id was given twice");
        ids_total += all;
        for n in 1..=3u64 {
            let ids: Vec<u64> = c
                .query(format!("SELECT id FROM {table} WHERE gw = {n} ORDER BY k"))
                .await
                .unwrap();
            assert!(
                ids.windows(2).all(|w| w[0] < w[1]),
                "{table}: gateway {n}'s ids don't increase in its insert order"
            );
        }
    }
    println!(
        "{} transfers ({} retried), {} snapshots, {} ids inserted ({ids_total} rows) in {bank_s} s; \
         {prepared} remote prepares, {delegated} commits coordinated by a participant, \
         {handed} hand-offs; leaders {seen:?} -> {after:?}",
        done.load(Ordering::Relaxed),
        retried.load(Ordering::Relaxed),
        snapshots.load(Ordering::Relaxed),
        inserted.load(Ordering::Relaxed)
    );
    assert!(done.load(Ordering::Relaxed) > 0, "no transfer committed");
    assert!(ids_total >= inserted.load(Ordering::Relaxed));
    assert!(
        handed < 0.5,
        "a login was handed to another gateway ({handed})"
    );
    assert!(
        delegated > 0.0,
        "no commit was coordinated by a participant"
    );
    assert_eq!(after, seen, "a leadership moved during the run");
}

/// Open sessions kept across cycles, by gateway and listener (`true`:
/// MariaDB), so 1,000 cycles don't open thousands of connections.
type Pool = BTreeMap<(u64, bool), Vec<Conn>>;

async fn pooled(env: &Env, pool: &mut Pool, g: u64, maria: bool, db: &str) -> Option<Conn> {
    if let Some(c) = pool.get_mut(&(g, maria)).and_then(Vec::pop) {
        return Some(c);
    }
    let mut c = Conn::new(env.opts_on(g, Some(db), maria)).await.ok()?;
    c.query_drop("SET SESSION innodb_lock_wait_timeout = 30")
        .await
        .ok()?;
    Some(c)
}

/// How one cycle ended: each transaction's error (`None`: it committed),
/// the first error's time after the cycle closed (the last waiter's lock
/// request sent) and after the wait phase began.
struct CycleEnd {
    ends: Vec<Option<u16>>,
    from_close: Duration,
    from_start: Duration,
}

/// A lock cycle over SQL: transaction `i` runs through gateway `gws[i]`
/// (its MariaDB listener with `maria`), locks `keys[i]`, then waits for
/// `keys[i + 1]` (the last for the first). `None` when a first lock was
/// refused (nothing waited).
async fn lock_cycle(
    env: &Env,
    pool: &mut Pool,
    db: &str,
    gws: &[u64],
    keys: &[u64],
    maria: bool,
) -> Option<CycleEnd> {
    let lock = |id: u64| format!("SELECT bal FROM acct WHERE id = {id} FOR UPDATE");
    let mut conns = Vec::new();
    for g in gws {
        conns.push((*g, pooled(env, pool, *g, maria, db).await?));
    }
    let mut ok = true;
    for ((_, c), k) in conns.iter_mut().zip(keys) {
        if c.query_drop("BEGIN").await.is_err() {
            ok = false;
        }
        if ok {
            let r: mysql_async::Result<Option<i64>> = c.query_first(lock(*k)).await;
            ok = r.is_ok();
        }
    }
    if !ok {
        for (g, mut c) in conns {
            if c.query_drop("ROLLBACK").await.is_ok() {
                pool.entry((g, maria)).or_default().push(c);
            }
        }
        return None;
    }
    let t0 = Instant::now();
    let n = keys.len();
    let mut tasks = Vec::new();
    for (i, (g, mut c)) in conns.into_iter().enumerate() {
        let q = lock(keys[(i + 1) % n]);
        tasks.push(tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(10 * i as u64)).await;
            let sent = t0.elapsed();
            let r: mysql_async::Result<Option<i64>> = c.query_first(q).await;
            let failed = r.err().map(|e| code(&e).unwrap_or(0));
            let at = t0.elapsed();
            let done = c
                .query_drop(if failed.is_none() {
                    "COMMIT"
                } else {
                    "ROLLBACK"
                })
                .await;
            let keep = (done.is_ok() && matches!(failed, None | Some(1213))).then_some((g, c));
            (failed, sent, at, keep)
        }));
    }
    let mut ends = Vec::new();
    let mut close = Duration::ZERO;
    let mut first = None::<Duration>;
    for t in tasks {
        let (f, sent, at, keep) = t.await.unwrap();
        close = close.max(sent);
        if f.is_some() {
            first = Some(first.map_or(at, |x: Duration| x.min(at)));
        }
        if let Some((g, c)) = keep {
            pool.entry((g, maria)).or_default().push(c);
        }
        ends.push(f);
    }
    let first = first.unwrap_or_default();
    Some(CycleEnd {
        ends,
        from_close: first.saturating_sub(close),
        from_start: first,
    })
}

/// A wait chain with no cycle: gateway 1's transaction holds `a`, gateway
/// 2's holds `b` and waits for `a`, gateway 3's waits for `b`; gateway 1
/// commits after `hold`. Every transaction must commit (a 1213 here is a
/// false abort). Returns the errors.
async fn lock_chain(
    env: &Env,
    db: &str,
    a: u64,
    b: u64,
    hold: Duration,
    maria: bool,
) -> Vec<Option<u16>> {
    let lock = |id: u64| format!("SELECT bal FROM acct WHERE id = {id} FOR UPDATE");
    let mut c = Vec::new();
    for g in 1..=3u64 {
        let mut x = Conn::new(env.opts_on(g, Some(db), maria)).await.unwrap();
        x.query_drop("SET SESSION innodb_lock_wait_timeout = 30")
            .await
            .unwrap();
        x.query_drop("BEGIN").await.unwrap();
        c.push(x);
    }
    let mut c3 = c.pop().unwrap();
    let mut c2 = c.pop().unwrap();
    let mut c1 = c.pop().unwrap();
    let r1: mysql_async::Result<Option<i64>> = c1.query_first(lock(a)).await;
    let r2: mysql_async::Result<Option<i64>> = c2.query_first(lock(b)).await;
    if r1.is_err() || r2.is_err() {
        for x in [&mut c1, &mut c2, &mut c3] {
            let _ = x.query_drop("ROLLBACK").await;
        }
        return vec![
            r1.err().map(|e| code(&e).unwrap_or(0)),
            r2.err().map(|e| code(&e).unwrap_or(0)),
        ];
    }
    let (e1, e2, e3) = tokio::join!(
        async {
            tokio::time::sleep(hold).await;
            c1.query_drop("COMMIT")
                .await
                .err()
                .map(|e| code(&e).unwrap_or(0))
        },
        async {
            let r: mysql_async::Result<Option<i64>> = c2.query_first(lock(a)).await;
            let e = r.err().map(|e| code(&e).unwrap_or(0));
            let _ = c2
                .query_drop(if e.is_none() { "COMMIT" } else { "ROLLBACK" })
                .await;
            e
        },
        async {
            tokio::time::sleep(Duration::from_millis(50)).await;
            let r: mysql_async::Result<Option<i64>> = c3.query_first(lock(b)).await;
            let e = r.err().map(|e| code(&e).unwrap_or(0));
            let _ = c3
                .query_drop(if e.is_none() { "COMMIT" } else { "ROLLBACK" })
                .await;
            e
        }
    );
    vec![e1, e2, e3]
}

fn pct(sorted: &[Duration], p: f64) -> Duration {
    if sorted.is_empty() {
        return Duration::ZERO;
    }
    let i = ((sorted.len() - 1) as f64 * p).round() as usize;
    sorted[i.min(sorted.len() - 1)]
}

fn spread(v: &mut [Duration]) -> String {
    v.sort();
    format!(
        "n={} p50 {:?} p99 {:?} max {:?}",
        v.len(),
        pct(v, 0.5),
        pct(v, 0.99),
        v.last().copied().unwrap_or_default()
    )
}

/// M14 step 7's live gate (SE1630 to SE1636 with S2's proxies; SE2031):
/// lock cycles over SQL through two and three gateways, on the MySQL and
/// the MariaDB listeners, `SPRIG_DL_CYCLES` (default 1,000) in all: each
/// ends with exactly one 1213 (the others commit), none by the 10 s
/// backstop; the 1213's latency from the cycle's close is printed per
/// cell and its p99 must be within `SPRIG_DL_P99_MS` (200) on clean links.
/// `SPRIG_DL_CHAINS` (default 50) wait chains without a cycle must all
/// commit (no false abort). Run it once on a clean stack and once with
/// `SPRIGDB_TEST_DEADLOCK_LOSS_PCT=5` on every gateway and `SPRIG_DL_LOSS=5`
/// (5% of the detector's peer messages lost; the test checks that reports
/// were lost).
#[tokio::test]
#[ignore = "live: tools/live/stack.sh up 3 with placement on, SPRIGDB_ENGINE_SHARD_LEADERS=spread, SPRIGDB_ENGINE_GLOBAL_SNAPSHOT=on, SPRIGDB_ENGINE_REMOTE_PARTICIPANT=on and SPRIGDB_ENGINE_SESSIONS_ANYWHERE=on (optionally SPRIGDB_TEST_DEADLOCK_LOSS_PCT=5)"]
async fn deadlock_cycles_across_gateways_at_scale() {
    let cycles = num("SPRIG_DL_CYCLES", 1_000);
    let chains = num("SPRIG_DL_CHAINS", 50);
    let loss = num("SPRIG_DL_LOSS", 0);
    let rows = 256;
    let b = bank("ns2_dlx", rows).await;
    let env = &b.env;
    let mut pool = Pool::new();
    // (three gateways, MariaDB listener) -> latencies from the cycle's close.
    let mut cells: BTreeMap<(bool, bool), Vec<Duration>> = BTreeMap::new();
    let mut starts: BTreeMap<bool, Vec<Duration>> = BTreeMap::new();
    let mut skipped = 0u64;
    let mut backstop = Vec::new();
    let mut wrong = Vec::new();
    let mut x: u64 = 0x2545_F491_4F6C_DD1D;
    let mut next = move || {
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        x
    };
    let t_all = Instant::now();
    for i in 0..cycles {
        let three = i % 2 == 1;
        let maria = (i / 2) % 2 == 1;
        let n = if three { 3 } else { 2 };
        let mut keys: Vec<u64> = Vec::new();
        while keys.len() < n {
            let k = next() % rows;
            if !keys.contains(&k) {
                keys.push(k);
            }
        }
        let gws: Vec<u64> = if three {
            vec![1, 2, 3]
        } else {
            let a = 1 + next() % 3;
            vec![a, 1 + a % 3]
        };
        let Some(end) = lock_cycle(env, &mut pool, "ns2_dlx", &gws, &keys, maria).await else {
            skipped += 1;
            continue;
        };
        let aborted = end.ends.iter().filter(|e| e.is_some()).count();
        let all_1213 = end.ends.iter().flatten().all(|c| *c == 1213);
        if aborted != 1 || !all_1213 {
            wrong.push((i, gws.clone(), keys.clone(), end.ends.clone()));
        } else if end.from_start > Duration::from_secs(9) {
            backstop.push((i, end.from_start));
        } else {
            cells
                .entry((three, maria))
                .or_default()
                .push(end.from_close);
            starts.entry(three).or_default().push(end.from_start);
        }
    }
    let cycles_took = t_all.elapsed();
    let mut false_aborts = Vec::new();
    for i in 0..chains {
        let a = next() % rows;
        let b2 = (a + 1 + next() % (rows - 1)) % rows;
        let ends = lock_chain(
            env,
            "ns2_dlx",
            a,
            b2,
            Duration::from_millis(600),
            i % 2 == 1,
        )
        .await;
        if ends.iter().any(Option::is_some) {
            false_aborts.push((i, a, b2, ends));
        }
    }
    let mut dropped = 0.0;
    for g in 1..=3 {
        dropped += env.metric(g, "sprig_deadlock_reports_lost_total", "").await;
    }
    let mut two: Vec<Duration> = cells
        .iter()
        .filter(|((t, _), _)| !*t)
        .flat_map(|(_, v)| v.iter().copied())
        .collect();
    let mut three: Vec<Duration> = cells
        .iter()
        .filter(|((t, _), _)| *t)
        .flat_map(|(_, v)| v.iter().copied())
        .collect();
    println!(
        "loss {loss}% ({dropped} detector reports lost): {cycles} cycles in {cycles_took:?} ({skipped} skipped: a first lock refused); from the cycle's close: two gateways {}; three gateways {}; backstop {backstop:?}; wrong ends {}; chains {chains}, false aborts {}",
        spread(&mut two),
        spread(&mut three),
        wrong.len(),
        false_aborts.len()
    );
    for ((t, m), v) in &mut cells {
        println!(
            "  cell {} gateways, {}: {}",
            if *t { 3 } else { 2 },
            if *m { "3307 MariaDB" } else { "3306 MySQL" },
            spread(v)
        );
    }
    for (t, v) in &mut starts {
        println!(
            "  from the wait phase's start, {} gateways: {}",
            if *t { 3 } else { 2 },
            spread(v)
        );
    }
    for w in wrong.iter().take(10) {
        println!("wrong: {w:?}");
    }
    for f in false_aborts.iter().take(10) {
        println!("false abort: {f:?}");
    }
    assert!(
        wrong.is_empty(),
        "cycles that didn't end with exactly one 1213"
    );
    assert!(
        false_aborts.is_empty(),
        "a chain without a cycle lost a transaction"
    );
    assert!(
        backstop.is_empty(),
        "cycles broken by the 10 s backstop, not the detector"
    );
    assert!(
        skipped * 10 < cycles,
        "too many cycles never formed: {skipped}"
    );
    if loss > 0 {
        assert!(
            dropped > 0.0,
            "no detector report was lost: is SPRIGDB_TEST_DEADLOCK_LOSS_PCT set on the gateways?"
        );
    } else {
        // M14's line: 1213 within 200 ms at p99 (clean links).
        let bound = Duration::from_millis(num("SPRIG_DL_P99_MS", 200));
        assert!(
            pct(&two, 0.99) <= bound && pct(&three, 0.99) <= bound,
            "p99 over {bound:?}"
        );
    }
    drop(pool);
    let (sum, count) = sum_of(env, 1, "ns2_dlx").await;
    assert_eq!((sum, count), (b.total, rows));
}

/// SE2033 (m15f's finding): with shard leaders spread, a merge of two
/// neighbouring shards that are led on two nodes, the first not the
/// tenant's home, gathers both on the home and runs. Before, the home
/// refused it (it didn't lead the first shard) and the first shard's
/// leader refused it (it didn't lead the second, nor the tenant's unit),
/// so it answered 39110 for good. The request goes round the gateways
/// every 300 ms, as a client retrying a retryable answer would.
#[tokio::test]
#[ignore = "live: tools/live/stack.sh up 3 with placement on, SPRIGDB_ENGINE_SHARD_LEADERS=spread, SPRIGDB_ENGINE_GLOBAL_SNAPSHOT=on and SPRIGDB_ENGINE_REMOTE_PARTICIPANT=on"]
async fn a_merge_of_shards_led_away_from_the_home_gathers_them_there() {
    let rows = 64;
    let b = bank("ns2_mg", rows).await;
    let env = &b.env;
    let tenant = env.tenant_id().await;
    let mut by_shard: Vec<(u32, u64)> = b
        .seen
        .iter()
        .filter_map(|(u, n)| {
            sprig_engine::shards::shard_of_unit(sprig_engine::UnitId(*u)).map(|(_, s)| (s, *n))
        })
        .collect();
    by_shard.sort_unstable();
    // Neighbours (shards are numbered in key order at a split) led on two
    // nodes, the first away from the home.
    let pair = by_shard.windows(2).find_map(|w| {
        let ((s1, n1), (s2, n2)) = (w[0], w[1]);
        if n1 != n2 && n1 != b.home {
            Some((s1, s2))
        } else if n1 != n2 && n2 != b.home {
            Some((s2, s1))
        } else {
            None
        }
    });
    let Some((a, c)) = pair else {
        panic!(
            "no neighbouring shards led on two nodes away from the home: {by_shard:?} (home {})",
            b.home
        );
    };
    println!(
        "merging shards {a} and {c}; leaders by shard {by_shard:?}, home {}",
        b.home
    );
    let t0 = Instant::now();
    let mut n = 1u64;
    let mut answers: BTreeMap<String, u32> = BTreeMap::new();
    let job = loop {
        let (st, v) = env
            .shards(n, "merge", &json!({"tenant": tenant, "shards": [a, c]}))
            .await;
        if st == 200 {
            break v["job"].as_u64().unwrap();
        }
        *answers
            .entry(format!(
                "gw{n} {st} {}",
                v["message"].as_str().unwrap_or("")
            ))
            .or_insert(0) += 1;
        assert!(
            st != 400 && t0.elapsed() < Duration::from_secs(60),
            "shards:merge [{a}, {c}] not taken in 60 s: {st} {v}; answers {answers:?}"
        );
        n = n % 3 + 1;
        tokio::time::sleep(Duration::from_millis(300)).await;
    };
    println!(
        "merge job {job} taken on gateway {n} after {:?}; refusals before: {answers:?}",
        t0.elapsed()
    );
    loop {
        let (_, l) = env.shards(b.home, "list", &json!({"tenant": tenant})).await;
        let done = l["jobs"].as_array().is_some_and(|j| {
            j.iter()
                .any(|x| x["job"].as_u64() == Some(job) && x["phase"] == "retired")
        });
        if done {
            break;
        }
        assert!(
            t0.elapsed() < Duration::from_secs(180),
            "merge job {job}: {l}"
        );
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    println!("merged in {:?}", t0.elapsed());
    for g in 1..=3 {
        let (sum, count) = sum_of(env, g, "ns2_mg").await;
        assert_eq!((sum, count), (b.total, rows), "gateway {g} after the merge");
    }
}

/// Runs `q` through `c`, retrying retryable refusals (reconnecting after a
/// lost session); the final result.
async fn exec_retrying(c: &mut Conn, opts: &OptsBuilder, q: &str) -> mysql_async::Result<()> {
    let mut tries = 0;
    loop {
        match c.query_drop(q).await {
            Err(e) if retryable(&e) && !matches!(code(&e), Some(1213 | 1205)) && tries < 200 => {
                tries += 1;
                tokio::time::sleep(Duration::from_millis(50)).await;
                if code(&e).is_none()
                    && let Ok(n) = Conn::new(opts.clone()).await
                {
                    *c = n;
                }
            }
            r => return r,
        }
    }
}

/// N2 M13 step 7 (N2P-11): unique and foreign keys of tables split four ways
/// with their shard leaders spread, through every gateway. A unique entry
/// and a parent row live in the shard their own key hashes to, often led by
/// another gateway, and their checks lock there through S2: a duplicate is
/// 1062 from any gateway (one of two racing inserts of a new value), a
/// child of a missing parent is 1452, a parent with children under
/// `RESTRICT` is 1451, `ON DELETE CASCADE` removes children in every shard,
/// and an insert of a child waits for a delete of its parent and then fails.
#[tokio::test]
#[ignore = "live: tools/live/stack.sh up 3 with placement on, SPRIGDB_ENGINE_SHARD_LEADERS=spread, SPRIGDB_ENGINE_GLOBAL_SNAPSHOT=on and SPRIGDB_ENGINE_REMOTE_PARTICIPANT=on"]
async fn unique_and_foreign_keys_across_shards_hold() {
    let db = "ns2_fk";
    let parents = 200u64;
    let b = bank(db, 64).await;
    let env = &b.env;
    let opts = env.opts(1, Some(db));
    let mut c = Conn::new(opts.clone()).await.unwrap();
    for q in [
        "CREATE TABLE par (id BIGINT NOT NULL PRIMARY KEY, code VARCHAR(20) NOT NULL, \
         UNIQUE KEY uc (code)) SHARDS = 4",
        "CREATE TABLE kid (id BIGINT NOT NULL PRIMARY KEY, pid BIGINT NOT NULL, KEY kp (pid), \
         CONSTRAINT fk_kid FOREIGN KEY (pid) REFERENCES par (id) ON DELETE CASCADE) SHARDS = 4",
        "CREATE TABLE pin (id BIGINT NOT NULL PRIMARY KEY, pid BIGINT NOT NULL, KEY kp (pid), \
         CONSTRAINT fk_pin FOREIGN KEY (pid) REFERENCES par (id)) SHARDS = 4",
    ] {
        exec_retrying(&mut c, &opts, q).await.unwrap();
    }
    let tenant = env.tenant_id().await;
    let mut watch: BTreeSet<u64> = BTreeSet::new();
    for s in 0..64u32 {
        if let Some(u) = sprig_engine::shards::shard_unit(tenant, s) {
            watch.insert(u.0);
        }
    }
    tokio::time::sleep(Duration::from_secs(3)).await;
    let lead = env.leaders(&watch).await;
    println!("shard leaders after the presplits: {lead:?}");
    let mut q = String::from("INSERT INTO par (id, code) VALUES ");
    for i in 0..parents {
        if i > 0 {
            q.push(',');
        }
        q.push_str(&format!("({i}, 'c{i}')"));
    }
    exec_retrying(&mut c, &opts, &q).await.unwrap();

    // 1. Children through every gateway: a missing parent is 1452.
    let mut kid_id = 0u64;
    for n in 1..=3u64 {
        let o = env.opts(n, Some(db));
        let mut g = Conn::new(o.clone()).await.unwrap();
        for i in 0..40u64 {
            let pid = (i * 37 + n * 11) % parents;
            exec_retrying(
                &mut g,
                &o,
                &format!("INSERT INTO kid (id, pid) VALUES ({kid_id}, {pid})"),
            )
            .await
            .unwrap();
            kid_id += 1;
            exec_retrying(
                &mut g,
                &o,
                &format!("INSERT INTO pin (id, pid) VALUES ({kid_id}, {pid})"),
            )
            .await
            .unwrap();
            kid_id += 1;
        }
        let e = exec_retrying(
            &mut g,
            &o,
            &format!(
                "INSERT INTO kid (id, pid) VALUES ({}, {})",
                9_000 + n,
                5_000 + n
            ),
        )
        .await
        .unwrap_err();
        assert_eq!(
            code(&e),
            Some(1452),
            "gateway {n}: a child of a missing parent: {e}"
        );
        // 2. A duplicate unique value, from any gateway.
        let e = exec_retrying(
            &mut g,
            &o,
            &format!(
                "INSERT INTO par (id, code) VALUES ({}, 'c{}')",
                10_000 + n,
                n * 7
            ),
        )
        .await
        .unwrap_err();
        assert_eq!(code(&e), Some(1062), "gateway {n}: a duplicate code: {e}");
    }

    // 3. Racing inserts of one new value through two gateways: one wins.
    let mut won = 0;
    let mut dup = 0;
    for r in 0..20u64 {
        let (o2, o3) = (env.opts(2, Some(db)), env.opts(3, Some(db)));
        let (mut g2, mut g3) = (
            Conn::new(o2.clone()).await.unwrap(),
            Conn::new(o3.clone()).await.unwrap(),
        );
        let q2 = format!(
            "INSERT INTO par (id, code) VALUES ({}, 'race{r}')",
            20_000 + 2 * r
        );
        let q3 = format!(
            "INSERT INTO par (id, code) VALUES ({}, 'race{r}')",
            20_001 + 2 * r
        );
        let (a, b2) = tokio::join!(
            exec_retrying(&mut g2, &o2, &q2),
            exec_retrying(&mut g3, &o3, &q3),
        );
        for x in [a, b2] {
            match x {
                Ok(()) => won += 1,
                Err(e) if matches!(code(&e), Some(1062 | 1213)) => dup += 1,
                Err(e) => panic!("race {r}: {e}"),
            }
        }
    }
    assert_eq!(
        won, 20,
        "exactly one insert of each raced value commits ({dup} refused)"
    );
    let (all, distinct): (u64, u64) = c
        .query_first("SELECT COUNT(*), COUNT(DISTINCT code) FROM par")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(all, distinct, "a unique value was stored twice");

    // 4. RESTRICT and CASCADE across shards.
    let pinned: Vec<u64> = c
        .query("SELECT DISTINCT pid FROM pin ORDER BY pid")
        .await
        .unwrap();
    let free: Vec<u64> = c
        .query("SELECT id FROM par WHERE id < 200 AND id NOT IN (SELECT pid FROM pin) ORDER BY id")
        .await
        .unwrap();
    let o3 = env.opts(3, Some(db));
    let mut g3 = Conn::new(o3.clone()).await.unwrap();
    let e = exec_retrying(
        &mut g3,
        &o3,
        &format!("DELETE FROM par WHERE id = {}", pinned[0]),
    )
    .await
    .unwrap_err();
    assert_eq!(code(&e), Some(1451), "a parent with RESTRICT children: {e}");
    // Children of the parents about to be deleted, through every gateway
    // (kid and pin above share their parents).
    for (i, p) in free.iter().take(10).enumerate() {
        for n in 1..=3u64 {
            let o = env.opts(n, Some(db));
            let mut g = Conn::new(o.clone()).await.unwrap();
            let id = 50_000 + i as u64 * 3 + n;
            exec_retrying(
                &mut g,
                &o,
                &format!("INSERT INTO kid (id, pid) VALUES ({id}, {p})"),
            )
            .await
            .unwrap_or_else(|e| panic!("gateway {n}: kid {id} of free parent {p}: {e}"));
        }
    }
    let mut cascaded = 0;
    for p in free.iter().take(10) {
        let before: u64 = c
            .query_first(format!("SELECT COUNT(*) FROM kid WHERE pid = {p}"))
            .await
            .unwrap()
            .unwrap();
        exec_retrying(&mut g3, &o3, &format!("DELETE FROM par WHERE id = {p}"))
            .await
            .unwrap_or_else(|e| panic!("gateway 3: cascade delete of parent {p}: {e}"));
        cascaded += before;
        for n in 1..=3u64 {
            let mut g = Conn::new(env.opts(n, Some(db))).await.unwrap();
            let left: u64 = g
                .query_first(format!("SELECT COUNT(*) FROM kid WHERE pid = {p}"))
                .await
                .unwrap()
                .unwrap();
            assert_eq!(
                left, 0,
                "gateway {n}: children of deleted parent {p} are left"
            );
        }
    }

    assert!(
        cascaded >= 30,
        "the deleted parents had {cascaded} children"
    );

    // 5. A child's insert waits for its parent's delete, then fails.
    let victim = free[10];
    let o1 = env.opts(1, Some(db));
    let o2 = env.opts(2, Some(db));
    let mut d = Conn::new(o1).await.unwrap();
    let mut ins = Conn::new(o2).await.unwrap();
    d.query_drop("BEGIN").await.unwrap();
    d.query_drop(format!("DELETE FROM par WHERE id = {victim}"))
        .await
        .unwrap();
    let t0 = Instant::now();
    let (r, ()) = tokio::join!(
        ins.query_drop(format!(
            "INSERT INTO kid (id, pid) VALUES (99999, {victim})"
        )),
        async {
            tokio::time::sleep(Duration::from_millis(800)).await;
            d.query_drop("COMMIT").await.unwrap();
        }
    );
    let waited = t0.elapsed();
    let e = r.unwrap_err();
    assert_eq!(
        code(&e),
        Some(1452),
        "the child of a parent deleted meanwhile: {e}"
    );
    assert!(
        waited >= Duration::from_millis(700),
        "the insert didn't wait: {waited:?}"
    );
    println!(
        "unique/FK across shards: {kid_id} children, 20 races (20 won, {dup} refused), {cascaded} children cascaded, wait {waited:?}"
    );
}

// ----- remote locks end with their transaction (lockleak, SE2590-SE2592) ---

const LOCKLEAK_IGNORE: &str = "live: tools/live/stack.sh up 3 with placement on, SPRIGDB_ENGINE_SHARD_LEADERS=spread, \
     SPRIGDB_ENGINE_REMOTE_PARTICIPANT=on, SPRIGDB_ENGINE_GLOBAL_SNAPSHOT=off, SPRIGDB_ENGINE_INSECURE_CLUSTER=true and \
     SPRIGDB_TEST_PART_FAULT=release_lost,prepare_unsent";

/// The stack (this test's own environment) runs with SE2592's hook on.
fn fault_on(want: &str) {
    let v = std::env::var("SPRIGDB_TEST_PART_FAULT").unwrap_or_default();
    assert!(
        v.split(',').any(|w| w.trim() == want),
        "start the stack with SPRIGDB_TEST_PART_FAULT including {want} ({LOCKLEAK_IGNORE})"
    );
}

/// A remote lock outlives nothing: a transaction on the home locks every
/// account (every shard's, those led away from the home through proxies)
/// within this bound once the transaction before it ended.
const FREED_WITHIN: Duration = Duration::from_secs(2);

/// Locks every account `FOR UPDATE` on gateway `n` with a 40 s lock wait,
/// then rolls back: the statement's answer and how long it took.
async fn lock_all(env: &Env, n: u64, db: &str) -> (Result<usize, Option<u16>>, Duration) {
    let mut c = Conn::new(env.opts(n, Some(db))).await.unwrap();
    c.query_drop("SET SESSION innodb_lock_wait_timeout = 40")
        .await
        .unwrap();
    c.query_drop("BEGIN").await.unwrap();
    let t0 = Instant::now();
    let r = c.query::<u64, _>("SELECT id FROM acct FOR UPDATE").await;
    let took = t0.elapsed();
    let _ = c.query_drop("ROLLBACK").await;
    (r.map(|v| v.len()).map_err(|e| code(&e)), took)
}

/// SE2590: the first send of each remote `Release` fails (the hook). The
/// coordinator sends it again, so the proxies' locks go at the rollback;
/// before, the Release was sent once, and the locks stayed until the
/// proxy's sweep (30 s), past the next transaction's 10 s cap (1205).
#[tokio::test]
#[ignore = "live: see LOCKLEAK_IGNORE (release_lost)"]
async fn a_rollback_whose_release_is_lost_once_frees_the_remote_locks() {
    fault_on("release_lost");
    let rows = 64;
    let b = bank_with("ns2_ll1", rows, 2).await;
    let env = &b.env;
    for round in 0..3 {
        let (r, took) = lock_all(env, b.home, "ns2_ll1").await;
        assert_eq!(
            r,
            Ok(rows as usize),
            "round {round}: the first transaction's locks"
        );
        let (r, took2) = lock_all(env, b.home, "ns2_ll1").await;
        println!(
            "round {round}: locked in {took:?}; the next transaction locked in {took2:?}: {r:?}"
        );
        assert_eq!(
            r,
            Ok(rows as usize),
            "round {round}: after a rollback ({took2:?})"
        );
        assert!(
            took2 < FREED_WITHIN,
            "round {round}: the rolled-back transaction's remote locks stayed {took2:?}"
        );
    }
    let retried = participant_calls(env, "release", "retried").await;
    println!("releases sent again: {retried}");
    assert!(
        retried > 0.0,
        "the hook didn't fire: no Release was sent again"
    );
}

/// SE2591: every remote `Prepare` fails before it leaves (the hook), so the
/// commit fails. Its proxies keep their pins and get their `Release` at
/// the rollback; before, the prepare unpinned first, the rollback sent
/// nothing, and the participant (which never saw the prepare) ignored the
/// abort: the locks stayed until the sweep.
#[tokio::test]
#[ignore = "live: see LOCKLEAK_IGNORE (prepare_unsent)"]
async fn a_commit_whose_prepare_never_left_frees_the_remote_locks() {
    fault_on("prepare_unsent");
    let rows = 64;
    let b = bank_with("ns2_ll2", rows, 2).await;
    let env = &b.env;
    for round in 0..3 {
        let mut c = Conn::new(env.opts(b.home, Some("ns2_ll2"))).await.unwrap();
        c.query_drop("BEGIN").await.unwrap();
        c.query_drop("UPDATE acct SET bal = bal + 1").await.unwrap();
        let commit = c.query_drop("COMMIT").await;
        println!("round {round}: the commit across shards answered {commit:?}");
        assert!(
            commit.is_err(),
            "round {round}: the hook didn't fail the commit"
        );
        drop(c);
        let (r, took) = lock_all(env, b.home, "ns2_ll2").await;
        println!("round {round}: the next transaction locked in {took:?}: {r:?}");
        assert_eq!(
            r,
            Ok(rows as usize),
            "round {round}: after the failed commit ({took:?})"
        );
        assert!(
            took < FREED_WITHIN,
            "round {round}: the failed commit's remote locks stayed {took:?}"
        );
    }
    let (sum, n) = sum_of(env, b.home, "ns2_ll2").await;
    assert_eq!(
        (sum, n),
        (b.total, rows),
        "a failed commit changed the bank"
    );
}

/// SE1626, as built: a statement rolled back keeps the insert locks it took
/// on shards led elsewhere until its transaction ends (another transaction
/// inserting those keys waits); once it ends, they go within the bound.
#[tokio::test]
#[ignore = "live: see LOCKLEAK_IGNORE (release_lost)"]
async fn a_statement_rolled_back_keeps_its_remote_insert_locks_until_the_transaction_ends() {
    fault_on("release_lost");
    let rows = 64;
    let b = bank_with("ns2_ll3", rows, 2).await;
    let env = &b.env;
    // Odd ids fall between the even accounts, in every shard; account 0
    // exists, so the statement fails at its last row (1062) and rolls back.
    let mut q = String::from("INSERT INTO acct (id, bal) VALUES ");
    for i in 0..rows {
        q.push_str(&format!("({},1),", 2 * i + 1));
    }
    let odd = q.trim_end_matches(',').to_owned();
    q.push_str("(0,1)");
    let mut c1 = Conn::new(env.opts(b.home, Some("ns2_ll3"))).await.unwrap();
    c1.query_drop("BEGIN").await.unwrap();
    let e = c1.query_drop(&q).await.expect_err("account 0 exists");
    assert_eq!(code(&e), Some(1062), "{e}");
    let mut c2 = Conn::new(env.opts(b.home, Some("ns2_ll3"))).await.unwrap();
    c2.query_drop("SET SESSION innodb_lock_wait_timeout = 1")
        .await
        .unwrap();
    c2.query_drop("BEGIN").await.unwrap();
    let held = c2.query_drop(&odd).await;
    println!("while the first transaction is open, the same inserts answered {held:?}");
    assert_eq!(
        held.as_ref().err().and_then(code),
        Some(1205),
        "the rolled-back statement's remote insert locks are kept until its transaction ends (SE1626)"
    );
    let _ = c2.query_drop("ROLLBACK").await;
    c1.query_drop("ROLLBACK").await.unwrap();
    c2.query_drop("SET SESSION innodb_lock_wait_timeout = 40")
        .await
        .unwrap();
    c2.query_drop("BEGIN").await.unwrap();
    let t0 = Instant::now();
    let r = c2.query_drop(&odd).await;
    let took = t0.elapsed();
    let _ = c2.query_drop("ROLLBACK").await;
    println!("after the rollback the inserts answered {r:?} in {took:?}");
    assert!(r.is_ok(), "after the rollback: {r:?}");
    assert!(
        took < FREED_WITHIN,
        "the remote insert locks stayed {took:?}"
    );
}

// ----- a KILL during a first remote lock wait (killwait, SE2620-SE2621) ----

const KILLWAIT_IGNORE: &str = "live: tools/live/stack.sh up 3 with placement on, SPRIGDB_ENGINE_SHARD_LEADERS=spread, \
     SPRIGDB_ENGINE_REMOTE_PARTICIPANT=on, SPRIGDB_ENGINE_GLOBAL_SNAPSHOT=off and SPRIGDB_ENGINE_INSECURE_CLUSTER=true";

/// A KILL ends a statement's remote lock wait within this bound.
const KILLED_WITHIN: Duration = Duration::from_secs(1);

/// The coordinators' `lock` calls to other nodes' participants, over every
/// gateway (any outcome).
async fn lock_calls(env: &Env) -> f64 {
    let mut s = 0.0;
    for outcome in ["ok", "refused", "gone"] {
        s += participant_calls(env, "lock", outcome).await;
    }
    s
}

/// Whether gateway `n`'s `SHOW FULL PROCESSLIST` lists connection `id`.
async fn listed(env: &Env, n: u64, id: u64) -> bool {
    let mut c = Conn::new(env.opts(n, None)).await.unwrap();
    let rows: Vec<mysql_async::Row> = c.query("SHOW FULL PROCESSLIST").await.unwrap();
    rows.iter()
        .any(|r| r.get_opt::<u64, usize>(0).and_then(Result::ok) == Some(id))
}

/// A row of `db.acct` (ids `0..rows`) whose shard the coordinator of
/// gateway `n`'s sessions reaches through another node's participant: its
/// `FOR UPDATE` adds to the coordinators' `lock` calls.
async fn remote_row(env: &Env, n: u64, db: &str, rows: u64) -> u64 {
    let mut c = Conn::new(env.opts(n, Some(db))).await.unwrap();
    for k in (0..rows).step_by(3) {
        let before = lock_calls(env).await;
        c.query_drop("BEGIN").await.unwrap();
        let r: mysql_async::Result<Option<i64>> = c
            .query_first(format!("SELECT bal FROM acct WHERE id = {k} FOR UPDATE"))
            .await;
        let _ = c.query_drop("ROLLBACK").await;
        let calls = lock_calls(env).await - before;
        if r.is_ok() && calls > 0.0 {
            println!("account {k}: {calls} remote lock call(s) from gateway {n}'s coordinator");
            return k;
        }
    }
    panic!(
        "no account of {db} is locked through another node from gateway {n} ({KILLWAIT_IGNORE})"
    );
}

/// SE2620: `KILL QUERY` (and `KILL`) of a session whose transaction waits
/// for its first lock on a shard led on another node. The front end answers
/// 1317 at once (it drops the statement's future), but before the fix
/// nothing reached the shard's leader: the first lock had no pin, and the
/// dropped wait sent nothing. The proxy went on waiting, took the lock once
/// the holder let it go, and kept it until the killed session's transaction
/// ended (a third session: 1205 after 10 s). Now the statement answers
/// within [`KILLED_WITHIN`] and its wait is gone on the shard's leader:
/// once the holder rolls back, a third session locks the row at once.
#[tokio::test]
#[ignore = "live: see KILLWAIT_IGNORE"]
async fn a_kill_during_a_first_remote_lock_wait_ends_it_at_once() {
    let rows = 64;
    let db = "ns2_kw";
    let b = bank_with(db, rows, 1).await;
    let env = &b.env;
    let home = b.home;
    let k = remote_row(env, home, db, rows).await;
    let lock_k = format!("SELECT bal FROM acct WHERE id = {k} FOR UPDATE");
    // Rounds 0 to 2: KILL QUERY through gateways 1, 2 and 3; round 3: KILL.
    // `SPRIG_KW_ROUNDS` (a comma list) runs only those.
    let only: Option<Vec<u64>> = std::env::var("SPRIG_KW_ROUNDS")
        .ok()
        .map(|v| v.split(',').filter_map(|r| r.trim().parse().ok()).collect());
    for round in (0..4u64).filter(|r| only.as_ref().is_none_or(|o| o.contains(r))) {
        let killer_gw = round % 3 + 1;
        let query_only = round < 3;
        let mut holder = Conn::new(env.opts(home, Some(db))).await.unwrap();
        holder.query_drop("BEGIN").await.unwrap();
        let _: Option<i64> = holder.query_first(&lock_k).await.unwrap();
        let mut waiter = Conn::new(env.opts(home, Some(db))).await.unwrap();
        let wid: u64 = waiter
            .query_first("SELECT CONNECTION_ID()")
            .await
            .unwrap()
            .unwrap();
        waiter
            .query_drop("SET SESSION innodb_lock_wait_timeout = 10")
            .await
            .unwrap();
        waiter.query_drop("BEGIN").await.unwrap();
        let mut killer = Conn::new(env.opts(killer_gw, Some(db))).await.unwrap();
        let kill = if query_only {
            format!("KILL QUERY {wid}")
        } else {
            format!("KILL {wid}")
        };
        let w0 = Instant::now();
        let (r, killed_at) = tokio::join!(
            async {
                let r: mysql_async::Result<Option<i64>> = waiter.query_first(&lock_k).await;
                (r, w0.elapsed())
            },
            async {
                tokio::time::sleep(Duration::from_millis(700)).await;
                let at = w0.elapsed();
                killer.query_drop(&kill).await.unwrap();
                at
            }
        );
        let (r, answered) = r;
        let took = answered.saturating_sub(killed_at);
        println!(
            "round {round}: {kill} through gateway {killer_gw} (coordinator {home}): {:?} {took:?} after the kill",
            r.as_ref().map_err(code)
        );
        if query_only {
            assert_eq!(
                r.as_ref().err().and_then(code),
                Some(1317),
                "round {round}: the waiter's answer to {kill} ({took:?}): {r:?}"
            );
        } else {
            assert!(r.is_err(), "round {round}: the waiter got the row: {r:?}");
            // The session ends once its statement does.
            let mut gone = None;
            while w0.elapsed() < Duration::from_secs(15) {
                if !listed(env, home, wid).await {
                    gone = Some(w0.elapsed().saturating_sub(killed_at));
                    break;
                }
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
            println!(
                "round {round}: the killed session left the process list {gone:?} after the kill"
            );
            let gone = gone.expect("the killed session never left the process list");
            assert!(
                gone < KILLED_WITHIN,
                "round {round}: the killed session stayed {gone:?}"
            );
        }
        assert!(
            took < KILLED_WITHIN,
            "round {round}: {kill} took {took:?} to end the remote lock wait"
        );
        // The killed wait is gone on the shard's leader.
        holder.query_drop("ROLLBACK").await.unwrap();
        let mut third = Conn::new(env.opts(home, Some(db))).await.unwrap();
        third
            .query_drop("SET SESSION innodb_lock_wait_timeout = 10")
            .await
            .unwrap();
        third.query_drop("BEGIN").await.unwrap();
        let t0 = Instant::now();
        let r3: mysql_async::Result<Option<i64>> = third.query_first(&lock_k).await;
        let took3 = t0.elapsed();
        let _ = third.query_drop("ROLLBACK").await;
        println!(
            "round {round}: after the holder's rollback a third session locked it in {took3:?}: {:?}",
            r3.as_ref().map_err(code)
        );
        assert!(r3.is_ok(), "round {round}: the third session: {r3:?}");
        assert!(
            took3 < FREED_WITHIN,
            "round {round}: the killed statement's wait kept the row {took3:?}"
        );
        if query_only {
            waiter.query_drop("ROLLBACK").await.unwrap();
        }
    }
}

/// SE2622 (review19 L3): an interrupt that comes late, as a resend after a
/// lost answer would (SE2592's hook `interrupt_late` sends each one again a
/// second later), leaves the next statement's lock wait on the same proxy
/// alone. Before, the participant ended whatever wait the transaction had
/// there, so the next statement failed with a spurious 1317 about 1 s in;
/// now it waits on, and gets the row when the holder rolls back.
#[tokio::test]
#[ignore = "live: see KILLWAIT_IGNORE, plus SPRIGDB_TEST_PART_FAULT=interrupt_late"]
async fn a_late_interrupt_leaves_the_next_statements_lock_wait_alone() {
    fault_on("interrupt_late");
    let rows = 64;
    let db = "ns2_kw2";
    let b = bank_with(db, rows, 1).await;
    let env = &b.env;
    let home = b.home;
    let k = remote_row(env, home, db, rows).await;
    let lock_k = format!("SELECT bal FROM acct WHERE id = {k} FOR UPDATE");
    for round in 0..3u64 {
        let killer_gw = round % 3 + 1;
        let mut holder = Conn::new(env.opts(home, Some(db))).await.unwrap();
        holder.query_drop("BEGIN").await.unwrap();
        let _: Option<i64> = holder.query_first(&lock_k).await.unwrap();
        let mut waiter = Conn::new(env.opts(home, Some(db))).await.unwrap();
        let wid: u64 = waiter
            .query_first("SELECT CONNECTION_ID()")
            .await
            .unwrap()
            .unwrap();
        waiter
            .query_drop("SET SESSION innodb_lock_wait_timeout = 10")
            .await
            .unwrap();
        waiter.query_drop("BEGIN").await.unwrap();
        let mut killer = Conn::new(env.opts(killer_gw, Some(db))).await.unwrap();
        let (r, ()) = tokio::join!(waiter.query_first::<Option<i64>, _>(&lock_k), async {
            tokio::time::sleep(Duration::from_millis(700)).await;
            killer
                .query_drop(format!("KILL QUERY {wid}"))
                .await
                .unwrap();
        });
        assert_eq!(
            r.as_ref().err().and_then(code),
            Some(1317),
            "round {round}: the killed statement: {r:?}"
        );
        // The next statement waits on the same proxy; the late interrupt
        // lands about 1 s after the kill; the holder lets go at 2.5 s.
        let t0 = Instant::now();
        let (r2, ()) = tokio::join!(waiter.query_first::<Option<i64>, _>(&lock_k), async {
            tokio::time::sleep(Duration::from_millis(2_500)).await;
            holder.query_drop("ROLLBACK").await.unwrap();
        });
        let took = t0.elapsed();
        println!(
            "round {round}: after KILL QUERY through gateway {killer_gw}, the next statement answered {:?} in {took:?}",
            r2.as_ref().map_err(code)
        );
        assert!(
            r2.is_ok(),
            "round {round}: the next statement's wait was ended ({took:?}): {r2:?}"
        );
        assert!(
            took >= Duration::from_millis(2_400),
            "round {round}: the next statement got the row before the holder let go ({took:?})"
        );
        waiter.query_drop("ROLLBACK").await.unwrap();
    }
}

/// SE2651 (review21 L1): a killed statement's first interrupt is lost
/// (`SPRIGDB_TEST_PART_FAULT=interrupt_lost`; a failed call, or one that
/// overtook its `Lock`, does the same), and the session's next locking
/// statement reaches the proxy before the resend 250 ms later. That
/// request is refused at once (the killed statement's request still holds
/// the proxy). Before, it also removed the killed statement's place in the
/// serving node's record, so every resend was ignored: the killed wait went
/// on and took the row once the holder let go (here 2.5 s after the kill,
/// past every resend), and a third session got 1205 after 10 s. Now the
/// resend lands and the row is free at the holder's rollback. (A holder
/// that lets go inside the 250 ms before the resend still gives the row to
/// the killed wait: SE2620's window, see SE2651.)
#[tokio::test]
#[ignore = "live: see KILLWAIT_IGNORE, plus SPRIGDB_TEST_PART_FAULT=interrupt_lost"]
async fn a_kill_whose_next_statement_is_refused_still_ends_its_wait() {
    fault_on("interrupt_lost");
    let rows = 64;
    let db = "ns2_kw3";
    let b = bank_with(db, rows, 1).await;
    let env = &b.env;
    let home = b.home;
    let k = remote_row(env, home, db, rows).await;
    let lock_k = format!("SELECT bal FROM acct WHERE id = {k} FOR UPDATE");
    for round in 0..3u64 {
        let killer_gw = round % 3 + 1;
        let mut holder = Conn::new(env.opts(home, Some(db))).await.unwrap();
        holder.query_drop("BEGIN").await.unwrap();
        let _: Option<i64> = holder.query_first(&lock_k).await.unwrap();
        let mut waiter = Conn::new(env.opts(home, Some(db))).await.unwrap();
        let wid: u64 = waiter
            .query_first("SELECT CONNECTION_ID()")
            .await
            .unwrap()
            .unwrap();
        waiter
            .query_drop("SET SESSION innodb_lock_wait_timeout = 10")
            .await
            .unwrap();
        waiter.query_drop("BEGIN").await.unwrap();
        let mut killer = Conn::new(env.opts(killer_gw, Some(db))).await.unwrap();
        let w0 = Instant::now();
        let (r, killed_at) = tokio::join!(waiter.query_first::<Option<i64>, _>(&lock_k), async {
            tokio::time::sleep(Duration::from_millis(700)).await;
            let at = w0.elapsed();
            killer
                .query_drop(format!("KILL QUERY {wid}"))
                .await
                .unwrap();
            at
        });
        assert_eq!(
            r.as_ref().err().and_then(code),
            Some(1317),
            "round {round}: the killed statement: {r:?}"
        );
        // The next statement, at once: it must reach the proxy before the
        // killed statement's resend (250 ms after the lost first send).
        let r2: mysql_async::Result<Option<i64>> = waiter.query_first(&lock_k).await;
        let next_at = w0.elapsed().saturating_sub(killed_at);
        println!(
            "round {round}: KILL QUERY through gateway {killer_gw}; the next statement answered {:?} {next_at:?} after the kill",
            r2.as_ref().map_err(code)
        );
        assert!(
            next_at < Duration::from_millis(200),
            "round {round}: the next statement came {next_at:?} after the kill (the window is the 250 ms resend)"
        );
        // Past the killed statement's resends (8, 250 ms apart).
        tokio::time::sleep(Duration::from_millis(2_500).saturating_sub(next_at)).await;
        holder.query_drop("ROLLBACK").await.unwrap();
        let mut third = Conn::new(env.opts(home, Some(db))).await.unwrap();
        third
            .query_drop("SET SESSION innodb_lock_wait_timeout = 10")
            .await
            .unwrap();
        third.query_drop("BEGIN").await.unwrap();
        let t0 = Instant::now();
        let r3: mysql_async::Result<Option<i64>> = third.query_first(&lock_k).await;
        let took3 = t0.elapsed();
        let _ = third.query_drop("ROLLBACK").await;
        println!(
            "round {round}: after the holder's rollback a third session locked it in {took3:?}: {:?}",
            r3.as_ref().map_err(code)
        );
        assert!(r3.is_ok(), "round {round}: the third session: {r3:?}");
        assert!(
            took3 < FREED_WITHIN,
            "round {round}: the killed statement's wait kept the row {took3:?}"
        );
        let _ = waiter.query_drop("ROLLBACK").await;
    }
}
