//! rrorder (SE2657): a multi-statement read transaction whose later
//! statement reads a shard led on another node, under steady writes.
//!
//! A read view with remote reads takes `limit = now + max_offset` when it
//! opens (SE1612). A remote read that meets a version in `(view, limit]`
//! restarts its statement only while no earlier statement read at the view
//! (SE1613); otherwise the transaction ends with 1213. So a REPEATABLE READ
//! transaction that reads the tenant's own unit first and a shard led
//! elsewhere second ends with 1213 whenever that shard took a write in about
//! the last `max_offset`. MySQL and MariaDB never end a read-only REPEATABLE
//! READ transaction with 1213.
//!
//! The layout: three replicated gateways, placement on, shard leaders spread
//! (`SPRIGDB_ENGINE_SHARD_LEADERS=spread`), remote participants on (so the
//! writers' commits into shards led elsewhere leave those leaderships
//! where they are), balancer off, `replication.global_snapshot` on (the
//! default). Table `ua` is unsplit (the tenant's own unit), `sa` is split
//! four ways; the grand total is always 80,000. Writers and readers run on
//! the tenant's home gateway.
//!
//! ```sh
//! SPRIGDB_ENGINE_SHARD_LEADERS=spread SPRIGDB_ENGINE_REMOTE_PARTICIPANT=on \
//!   SPRIGDB_ENGINE_GLOBAL_SNAPSHOT=on SPRIG_LIVE_PLACEMENT=on \
//!   SPRIGDB_ENGINE_INSECURE_CLUSTER=true tools/live/stack.sh up 3
//! tools/live/stack.sh tenant live
//! tools/live/stack.sh ctl settings set balancer.mode off --scope dc:dc-a --reason test --yes
//! eval "$(tools/live/stack.sh env live | sed 's/^/export /')"
//! cargo test -p sprig-gateway --test rr_uncertainty_live -- --ignored --nocapture \
//!   a_read_only_repeatable_read_transaction_reading_a_shard_second_never_gets_1213
//! ```
//!
//! Two tests, each on a fresh stack of its own:
//! - `a_read_only_repeatable_read_transaction_reading_a_shard_second_never_gets_1213`:
//!   the reproducer. Two writers at full speed, two readers running
//!   `START TRANSACTION READ ONLY; SELECT SUM(bal) FROM ua; SELECT SUM(bal)
//!   FROM sa; COMMIT` for up to 15 s. It fails when any of them ends with
//!   1213 (it fails on the code of 19 Dec 2026), and also when no read of
//!   `sa` was remote (the layout didn't reach the window).
//! - `rr_uncertainty_reach`: the measurement (never fails on 1213). Phases
//!   in `RRU_PHASES` (default `cost,matrix,rate,offset`): the cost of a
//!   remote point read, every statement order under every isolation, a
//!   write-rate sweep and a clock-offset sweep (one gateway restarted with
//!   `SPRIGDB_TEST_CLOCK_OFFSET_MS`; needs `SPRIG_LIVE_PORT`,
//!   `SPRIG_LIVE_STATE` and `SPRIG_LIVE_BIN` exported). `RRU_TXNS` (1,000)
//!   and `RRU_SECS` (60) end a cell.
//!
//! Both work in `rru_db`, dropped at the start.

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::too_many_lines,
    clippy::print_stdout,
    clippy::cast_possible_truncation,
    clippy::cast_possible_wrap,
    clippy::cast_sign_loss,
    clippy::cast_precision_loss,
    clippy::similar_names,
    clippy::large_futures,
    clippy::items_after_statements,
    clippy::too_many_arguments,
    clippy::many_single_char_names,
    clippy::type_complexity,
    missing_docs
)]

use std::collections::{BTreeMap, BTreeSet};
use std::fmt::Write as _;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::{Duration, Instant};

use mysql_async::prelude::Queryable;
use mysql_async::{Conn, OptsBuilder, SslOpts};
use serde_json::Value;
use sprig_catalog::units;
use sprig_meta::{EtcdConfig, EtcdStore, MetaStore, Tier};
use tokio::io::{AsyncReadExt, AsyncWriteExt};

const IGNORE: &str = "live: tools/live/stack.sh up 3 with placement on, \
     SPRIGDB_ENGINE_SHARD_LEADERS=spread, SPRIGDB_ENGINE_REMOTE_PARTICIPANT=on, \
     balancer off, and a tenant";
const DB: &str = "rru_db";
/// Accounts in `ua` (the tenant's own unit) and in `sa` (split four ways).
const UA: i64 = 40;
const SA: i64 = 40;
const OPENING: i64 = 1000;
const TOTAL: i64 = (UA + SA) * OPENING;
const GATEWAYS: u64 = 3;

fn var(k: &str) -> String {
    std::env::var(k).unwrap_or_else(|_| panic!("{k} is not set ({IGNORE})"))
}

fn env_or(k: &str, d: &str) -> String {
    std::env::var(k).unwrap_or_else(|_| d.to_owned())
}

fn root() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../..")
}

fn base() -> u64 {
    std::env::var("SPRIG_LIVE_PORT")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(45_000)
}

/// Gateway `n`'s readyz/metrics port (stack.sh's rule for gateways 1-5).
fn readyz_port(n: u64) -> u64 {
    base() + 90 + n
}

/// Gateway `n`'s HTTP (Admin API) address.
fn http_addr(n: u64) -> String {
    std::env::var(format!("SPRIG_LIVE_GW{n}_HTTP"))
        .unwrap_or_else(|_| format!("127.0.0.1:{}", base() + 100 * n + 1))
}

fn opts(n: u64, db: &str) -> OptsBuilder {
    let addr = var(&format!("SPRIG_LIVE_GW{n}_MYSQL"));
    let (host, port) = addr.rsplit_once(':').unwrap();
    OptsBuilder::default()
        .ip_or_hostname(host)
        .tcp_port(port.parse().unwrap())
        .user(Some(var("SPRIG_LIVE_USER")))
        .pass(Some(var("SPRIG_LIVE_PASSWORD")))
        .db_name((!db.is_empty()).then_some(db))
        .prefer_socket(false)
        .ssl_opts(Some(
            SslOpts::default().with_danger_accept_invalid_certs(true),
        ))
}

fn code(e: &mysql_async::Error) -> String {
    match e {
        mysql_async::Error::Server(s) => format!("{} {}", s.code, s.message),
        other => other.to_string(),
    }
}

/// Runs `q` through gateway `n`, retrying while the cluster settles.
async fn sql(n: u64, db: &str, q: &str) {
    let t0 = Instant::now();
    loop {
        let r = match Conn::new(opts(n, db)).await {
            Ok(mut c) => {
                let r = c.query_drop(q).await;
                let _ = c.disconnect().await;
                r
            }
            Err(e) => Err(e),
        };
        match r {
            Ok(()) => return,
            Err(e) => {
                assert!(t0.elapsed() < Duration::from_secs(60), "{q}: {}", code(&e));
                tokio::time::sleep(Duration::from_millis(300)).await;
            }
        }
    }
}

async fn http_text(addr: &str, path: &str) -> Option<String> {
    // A paused (SIGSTOPped) gateway accepts and never answers.
    tokio::time::timeout(Duration::from_secs(3), http_text_once(addr, path))
        .await
        .ok()
        .flatten()
}

async fn http_text_once(addr: &str, path: &str) -> Option<String> {
    let mut s = tokio::net::TcpStream::connect(addr).await.ok()?;
    let req = format!("GET {path} HTTP/1.0\r\nHost: {addr}\r\n\r\n");
    s.write_all(req.as_bytes()).await.ok()?;
    let mut out = Vec::new();
    let _ = s.read_to_end(&mut out).await;
    let text = String::from_utf8_lossy(&out);
    let (head, body) = text.split_once("\r\n\r\n")?;
    if head.to_ascii_lowercase().contains("chunked") {
        let a = body.find('{')?;
        let b = body.rfind('}')?;
        return Some(body[a..=b].to_owned());
    }
    Some(body.to_owned())
}

async fn http_json(addr: &str, path: &str) -> Value {
    match http_text(addr, path).await {
        Some(t) => serde_json::from_str(&t).unwrap_or(Value::Null),
        None => Value::Null,
    }
}

/// `metric` on gateway `n` summed over the label sets containing `label`
/// (every label set with `""`). Panics when the gateway's metrics don't
/// answer (an unreachable listener never counts 0).
async fn metric_with(n: u64, metric: &str, label: &str) -> f64 {
    let text = http_text(&format!("127.0.0.1:{}", readyz_port(n)), "/metrics")
        .await
        .unwrap_or_else(|| panic!("gateway {n}'s /metrics doesn't answer"));
    assert!(!text.is_empty(), "gateway {n}'s /metrics is empty");
    let mut sum = 0.0;
    for l in text.lines() {
        let Some((name, v)) = l.rsplit_once(' ') else {
            continue;
        };
        let matches = if label.is_empty() {
            name == metric || name.starts_with(&format!("{metric}{{"))
        } else {
            name.starts_with(&format!("{metric}{{")) && name.contains(label)
        };
        if matches {
            sum += v.parse::<f64>().unwrap_or(0.0);
        }
    }
    sum
}

async fn stores() -> (Arc<dyn MetaStore>, Arc<dyn MetaStore>) {
    let cfg = EtcdConfig::new(vec![var("SPRIG_LIVE_ETCD")]);
    let dc_id = sprig_common::ids::DcId::new(
        std::env::var("SPRIG_LIVE_DC").unwrap_or_else(|_| "dc-a".into()),
    )
    .unwrap();
    let global: Arc<dyn MetaStore> =
        Arc::new(EtcdStore::connect(Tier::Global, &cfg).await.unwrap());
    let dc: Arc<dyn MetaStore> = Arc::new(EtcdStore::connect(Tier::Dc(dc_id), &cfg).await.unwrap());
    (global, dc)
}

async fn tenant_id(global: &dyn MetaStore, name: &str) -> u64 {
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
            && r.body.name == name
        {
            return r.body.tenant_id;
        }
    }
    panic!("no tenant {name} in the directory");
}

fn shard_unit_of(tenant: u64, u: u64) -> bool {
    let id = sprig_engine::UnitId(u);
    !sprig_engine::shards::is_reference_unit(id)
        && sprig_engine::shards::shard_of_unit(id).is_some_and(|(t, _)| t == tenant)
}

/// Every unit of `tenant` some gateway leads: unit -> (node, committed).
async fn leaders(tenant: u64) -> BTreeMap<u64, (u64, u64)> {
    let mut out = BTreeMap::new();
    for n in 1..=GATEWAYS {
        let v = http_json(&http_addr(n), "/admin/v1/engine/units").await;
        if let Some(a) = v["units"].as_array() {
            for u in a {
                if let Some(id) = u["unit"].as_u64()
                    && (id == tenant || shard_unit_of(tenant, id))
                    && u["leading"].as_bool() == Some(true)
                {
                    out.insert(id, (n, u["committed"].as_u64().unwrap_or(0)));
                }
            }
        }
    }
    out
}

fn leader_map(l: &BTreeMap<u64, (u64, u64)>) -> BTreeMap<u64, u64> {
    l.iter().map(|(u, (n, _))| (*u, *n)).collect()
}

#[derive(Clone, Debug)]
struct Layout {
    tenant: u64,
    home: u64,
    voters: Vec<u64>,
    /// `sa`'s shard units and the node leading each.
    shards: BTreeMap<u64, u64>,
    /// `sa` key -> its shard unit (when found).
    key_unit: BTreeMap<i64, u64>,
}

impl Layout {
    fn keys_in(&self, unit: u64) -> Vec<i64> {
        self.key_unit
            .iter()
            .filter(|(_, u)| **u == unit)
            .map(|(k, _)| *k)
            .collect()
    }
}

/// Creates `rru_db` with `ua` and `sa` (split four ways) and waits until
/// `sa`'s four shard units have stable leaders, at least one of them away
/// from the home. `limit`: how long to wait.
async fn setup(limit: Duration) -> Layout {
    setup_as(limit, true).await
}

/// [`setup`]; with `spread` false the stack may lead `sa`'s shards
/// anywhere (home leaders: all on the home), and none needs to be away.
async fn setup_as(limit: Duration, spread: bool) -> Layout {
    let t0 = Instant::now();
    let (global, dc) = stores().await;
    let name = var("SPRIG_LIVE_TENANT");
    let tenant = tenant_id(global.as_ref(), &name).await;
    let d = units::read(dc.as_ref(), tenant).await.unwrap().unwrap();
    let home = d.home;
    let report = http_json(&http_addr(home), "/admin/v1/engine/units").await;
    if spread {
        assert_eq!(
            report["shard_leaders"], "spread",
            "start the stack with SPRIGDB_ENGINE_SHARD_LEADERS=spread ({IGNORE})"
        );
    } else {
        println!("rru: shard_leaders {}", report["shard_leaders"]);
    }
    sql(home, "", &format!("DROP DATABASE IF EXISTS {DB}")).await;
    sql(home, "", &format!("CREATE DATABASE {DB}")).await;
    sql(home, DB, "CREATE TABLE ua (id INT PRIMARY KEY, bal INT)").await;
    sql(
        home,
        DB,
        "CREATE TABLE sa (id INT PRIMARY KEY, bal INT) SHARDS = 4",
    )
    .await;
    let v: Vec<String> = (0..UA).map(|i| format!("({i}, {OPENING})")).collect();
    sql(home, DB, &format!("INSERT INTO ua VALUES {}", v.join(","))).await;
    let v: Vec<String> = (0..SA).map(|i| format!("({i}, {OPENING})")).collect();
    sql(home, DB, &format!("INSERT INTO sa VALUES {}", v.join(","))).await;
    let created = t0.elapsed();
    let mut last: BTreeMap<u64, u64> = BTreeMap::new();
    let mut stable_since = Instant::now();
    loop {
        let l = leader_map(&leaders(tenant).await);
        let shards: BTreeMap<u64, u64> = l
            .iter()
            .filter(|(u, _)| **u != tenant)
            .map(|(u, n)| (*u, *n))
            .collect();
        if shards != last {
            last = shards.clone();
            stable_since = Instant::now();
        }
        let away = shards.values().filter(|n| **n != home).count();
        if shards.len() == 4
            && (away >= 1 || !spread)
            && l.get(&tenant) == Some(&home)
            && stable_since.elapsed() >= Duration::from_secs(2)
        {
            println!(
                "rru: tenant {tenant} home {home} voters {:?}; tables made in {:.1}s; sa's shards and leaders {shards:?} ({away} away from the home) after {:.1}s",
                d.voters,
                created.as_secs_f64(),
                t0.elapsed().as_secs_f64()
            );
            return Layout {
                tenant,
                home,
                voters: d.voters.clone(),
                shards,
                key_unit: BTreeMap::new(),
            };
        }
        assert!(
            t0.elapsed() < limit,
            "sa's shard leaders never settled with one away from the home {home}: {l:?} (tenant {tenant}; want 4 shards)"
        );
        tokio::time::sleep(Duration::from_millis(250)).await;
    }
}

/// Finds each `sa` key's shard unit: a transaction of `+1` then `-1` on the
/// key (no writers running) moves only that unit's committed index.
async fn map_keys(lay: &mut Layout) {
    let mut c = Conn::new(opts(lay.home, DB)).await.unwrap();
    for k in 0..SA {
        for attempt in 0..5 {
            let before = leaders(lay.tenant).await;
            let r = async {
                c.query_drop("BEGIN").await?;
                c.query_drop(format!("UPDATE sa SET bal = bal + 1 WHERE id = {k}"))
                    .await?;
                c.query_drop(format!("UPDATE sa SET bal = bal - 1 WHERE id = {k}"))
                    .await?;
                c.query_drop("COMMIT").await
            }
            .await;
            if let Err(e) = r {
                let _ = c.query_drop("ROLLBACK").await;
                println!("rru: map key {k} attempt {attempt}: {}", code(&e));
                tokio::time::sleep(Duration::from_millis(200)).await;
                continue;
            }
            tokio::time::sleep(Duration::from_millis(30)).await;
            let after = leaders(lay.tenant).await;
            let moved: Vec<u64> = lay
                .shards
                .keys()
                .filter(|u| {
                    let b = before.get(u).map_or(0, |x| x.1);
                    let a = after.get(u).map_or(0, |x| x.1);
                    a > b
                })
                .copied()
                .collect();
            if moved.len() == 1 {
                lay.key_unit.insert(k, moved[0]);
                break;
            }
            println!("rru: map key {k} attempt {attempt}: units moved {moved:?}");
        }
    }
    let _ = c.disconnect().await;
    let mut per: BTreeMap<u64, Vec<i64>> = BTreeMap::new();
    for (k, u) in &lay.key_unit {
        per.entry(*u).or_default().push(*k);
    }
    println!(
        "rru: keys per shard unit (leader): {}; {} of {SA} keys mapped",
        per.iter()
            .map(|(u, ks)| format!("{u} (gw{}): {ks:?}", lay.shards[u]))
            .collect::<Vec<_>>()
            .join("; "),
        lay.key_unit.len()
    );
}

/// Transfers of 1 through gateway `home` until `stop`: mostly between a
/// `ua` row and an `sa` row (each commit crosses units), some within `ua`
/// and within `sa`. `rate`: this writer's commits per second (0: as fast
/// as it can). Counts commits, the commits that write `sa`, and failures.
#[derive(Clone)]
struct WriterCounts {
    stop: Arc<AtomicBool>,
    done: Arc<AtomicU64>,
    sa_done: Arc<AtomicU64>,
    failed: Arc<AtomicU64>,
}

impl WriterCounts {
    fn new() -> Self {
        Self {
            stop: Arc::new(AtomicBool::new(false)),
            done: Arc::new(AtomicU64::new(0)),
            sa_done: Arc::new(AtomicU64::new(0)),
            failed: Arc::new(AtomicU64::new(0)),
        }
    }
}

fn writer(
    home: u64,
    seed: i64,
    rate: f64,
    w: WriterCounts,
) -> tokio::task::JoinHandle<Vec<String>> {
    tokio::spawn(async move {
        let mut conn = Conn::new(opts(home, DB)).await.unwrap();
        let mut errs: Vec<String> = Vec::new();
        let mut round = seed;
        let gap = (rate > 0.0).then(|| Duration::from_secs_f64(1.0 / rate));
        let mut next = tokio::time::Instant::now();
        while !w.stop.load(Ordering::Relaxed) {
            round += 1;
            let (t1, a, t2, b) = match round % 10 {
                0 | 1 => ("ua", round * 7 % UA, "ua", (round * 13 + 5) % UA),
                2 | 3 => ("sa", round * 7 % SA, "sa", (round * 13 + 5) % SA),
                4..=6 => ("ua", round * 11 % UA, "sa", round * 17 % SA),
                _ => ("sa", round * 11 % SA, "ua", round * 17 % UA),
            };
            if t1 == t2 && a == b {
                continue;
            }
            if let Some(g) = gap {
                next += g;
                let now = tokio::time::Instant::now();
                if next > now {
                    tokio::time::sleep_until(next).await;
                } else if now - next > Duration::from_secs(1) {
                    next = now;
                }
            }
            let res = async {
                conn.query_drop("BEGIN").await?;
                conn.query_drop(format!("UPDATE {t1} SET bal = bal - 1 WHERE id = {a}"))
                    .await?;
                conn.query_drop(format!("UPDATE {t2} SET bal = bal + 1 WHERE id = {b}"))
                    .await?;
                conn.query_drop("COMMIT").await
            }
            .await;
            match res {
                Ok(()) => {
                    w.done.fetch_add(1, Ordering::Relaxed);
                    if t1 == "sa" || t2 == "sa" {
                        w.sa_done.fetch_add(1, Ordering::Relaxed);
                    }
                }
                Err(e) => {
                    w.failed.fetch_add(1, Ordering::Relaxed);
                    if errs.len() < 5 {
                        errs.push(code(&e));
                    }
                    let _ = conn.query_drop("ROLLBACK").await;
                    if matches!(e, mysql_async::Error::Io(_) | mysql_async::Error::Driver(_)) {
                        tokio::time::sleep(Duration::from_millis(200)).await;
                        if let Ok(c) = Conn::new(opts(home, DB)).await {
                            conn = c;
                        }
                    }
                }
            }
        }
        let _ = conn.disconnect().await;
        errs
    })
}

struct Writers {
    counts: WriterCounts,
    handles: Vec<tokio::task::JoinHandle<Vec<String>>>,
    label: String,
}

/// `n` writers sharing `rate` commits per second (0: full speed).
fn start_writers(home: u64, n: i64, rate: f64, label: &str) -> Writers {
    let counts = WriterCounts::new();
    let handles = (0..n)
        .map(|k| writer(home, k * 1_000_003, rate / n as f64, counts.clone()))
        .collect();
    Writers {
        counts,
        handles,
        label: label.to_owned(),
    }
}

async fn stop_writers(w: Writers) {
    w.counts.stop.store(true, Ordering::Relaxed);
    for h in w.handles {
        let errs = h.await.unwrap();
        if !errs.is_empty() {
            println!("rru: writers {}: errors (first): {errs:?}", w.label);
        }
    }
    println!(
        "rru: writers {}: {} commits ({} wrote sa), {} rolled back",
        w.label,
        w.counts.done.load(Ordering::Relaxed),
        w.counts.sa_done.load(Ordering::Relaxed),
        w.counts.failed.load(Ordering::Relaxed)
    );
}

/// The statement orders a reader transaction runs.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Order {
    UaSa,
    SaUa,
    SaSa,
    /// Two point reads on two shards (both led away from the home when
    /// possible).
    SaISaJ,
    /// Two point reads on one shard (led away from the home).
    SaK1SaK2,
    UaUa,
}

impl Order {
    fn name(self) -> &'static str {
        match self {
            Self::UaSa => "ua;sa",
            Self::SaUa => "sa;ua",
            Self::SaSa => "sa;sa",
            Self::SaISaJ => "sa(i);sa(j)",
            Self::SaK1SaK2 => "sa(k1);sa(k2)",
            Self::UaUa => "ua;ua",
        }
    }
}

const ORDERS: [Order; 6] = [
    Order::UaSa,
    Order::SaUa,
    Order::SaSa,
    Order::SaISaJ,
    Order::SaK1SaK2,
    Order::UaUa,
];

/// The isolation and transaction forms.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Iso {
    /// REPEATABLE READ, plain `BEGIN`.
    Rr,
    /// REPEATABLE READ, `START TRANSACTION READ ONLY`.
    RrRo,
    /// REPEATABLE READ, `START TRANSACTION WITH CONSISTENT SNAPSHOT, READ ONLY`.
    RrCs,
    /// READ COMMITTED, `READ ONLY`.
    RcRo,
    /// SERIALIZABLE, `READ ONLY`.
    SerRo,
    /// Autocommit: the two statements with no transaction.
    Auto,
}

impl Iso {
    fn name(self) -> &'static str {
        match self {
            Self::Rr => "RR BEGIN",
            Self::RrRo => "RR READ ONLY",
            Self::RrCs => "RR CONSISTENT SNAPSHOT RO",
            Self::RcRo => "RC READ ONLY",
            Self::SerRo => "SERIALIZABLE RO",
            Self::Auto => "autocommit",
        }
    }
    fn session(self) -> &'static str {
        match self {
            Self::RcRo => "SET SESSION TRANSACTION ISOLATION LEVEL READ COMMITTED",
            Self::SerRo => "SET SESSION TRANSACTION ISOLATION LEVEL SERIALIZABLE",
            _ => "SET SESSION TRANSACTION ISOLATION LEVEL REPEATABLE READ",
        }
    }
    fn begin(self) -> Option<&'static str> {
        match self {
            Self::Rr => Some("BEGIN"),
            Self::RrRo | Self::RcRo | Self::SerRo => Some("START TRANSACTION READ ONLY"),
            Self::RrCs => Some("START TRANSACTION WITH CONSISTENT SNAPSHOT, READ ONLY"),
            Self::Auto => None,
        }
    }
    /// Whether the two statements share one view (so the form can be
    /// checked across them).
    fn one_view(self) -> bool {
        matches!(self, Self::Rr | Self::RrRo | Self::RrCs | Self::SerRo)
    }
}

const ISOS: [Iso; 6] = [
    Iso::Rr,
    Iso::RrRo,
    Iso::RrCs,
    Iso::RcRo,
    Iso::SerRo,
    Iso::Auto,
];

#[derive(Clone, Copy, Debug)]
struct Keys {
    /// Two keys on two shards, and a second key on the first one's shard.
    i: i64,
    j: i64,
    k2: i64,
}

fn statements(o: Order, k: Keys) -> (String, String) {
    let sum = |t: &str| format!("SELECT CAST(SUM(bal) AS SIGNED) FROM {t}");
    let point = |id: i64| format!("SELECT CAST(bal AS SIGNED) FROM sa WHERE id = {id}");
    match o {
        Order::UaSa => (sum("ua"), sum("sa")),
        Order::SaUa => (sum("sa"), sum("ua")),
        Order::SaSa => (sum("sa"), sum("sa")),
        Order::SaISaJ => (point(k.i), point(k.j)),
        Order::SaK1SaK2 => (point(k.i), point(k.k2)),
        Order::UaUa => (sum("ua"), sum("ua")),
    }
}

/// One transaction: `Ok((first, second))`, or the error with the step it
/// came at (`begin`, `s1`, `s2`, `commit`).
async fn txn_once(c: &mut Conn, iso: Iso, q: &(String, String)) -> Result<(i64, i64), String> {
    if let Some(b) = iso.begin() {
        c.query_drop(b)
            .await
            .map_err(|e| format!("begin {}", code(&e)))?;
    }
    let mut step = "s1";
    let r = async {
        let a: Option<Option<i64>> = c.query_first(q.0.as_str()).await?;
        step = "s2";
        let b: Option<Option<i64>> = c.query_first(q.1.as_str()).await?;
        if iso.begin().is_some() {
            step = "commit";
            c.query_drop("COMMIT").await?;
        }
        Ok::<_, mysql_async::Error>((a.flatten().unwrap_or(-1), b.flatten().unwrap_or(-1)))
    }
    .await;
    match r {
        Ok(v) => Ok(v),
        Err(e) => {
            if iso.begin().is_some() {
                let _ = c.query_drop("ROLLBACK").await;
            }
            Err(format!("{step} {}", code(&e)))
        }
    }
}

/// Whether a result is right, `None` when the form can't be checked.
fn check(o: Order, iso: Iso, v: (i64, i64)) -> Option<bool> {
    if !iso.one_view() {
        return None;
    }
    match o {
        Order::UaSa | Order::SaUa => Some(v.0 + v.1 == TOTAL),
        Order::SaSa | Order::UaUa => Some(v.0 == v.1),
        Order::SaISaJ | Order::SaK1SaK2 => None,
    }
}

#[derive(Default)]
struct Part {
    txns: u64,
    e1213: u64,
    wrong: u64,
    checked: u64,
    lat_ms: Vec<f64>,
    /// Errors by step and code: count and a sample message.
    codes: BTreeMap<String, (u64, String)>,
    wrong_examples: Vec<String>,
}

/// `(p50, p99, max)` of `v` in ms (0s when empty).
fn pct(v: &[f64]) -> (f64, f64, f64) {
    if v.is_empty() {
        return (0.0, 0.0, 0.0);
    }
    let mut s = v.to_vec();
    s.sort_by(f64::total_cmp);
    let at = |q: f64| s[((s.len() as f64 * q).ceil() as usize).clamp(1, s.len()) - 1];
    (at(0.50), at(0.99), s[s.len() - 1])
}

/// The counters a cell is measured by, summed over the gateways (and the
/// remote reads on the home alone).
#[derive(Clone, Copy, Debug, Default)]
struct Counters {
    restarts: f64,
    aborts: f64,
    remote: f64,
    remote_home: f64,
}

async fn counters(home: u64) -> Counters {
    // The engine's counters reach /metrics every 2 s or so.
    tokio::time::sleep(Duration::from_secs(3)).await;
    let mut c = Counters::default();
    for n in 1..=GATEWAYS {
        c.restarts += metric_with(n, "sprig_snapshot_uncertainty_restarts_total", "").await;
        c.aborts += metric_with(n, "sprig_snapshot_uncertainty_aborts_total", "").await;
        let r = metric_with(n, "sprig_snapshot_remote_reads_total", "").await;
        c.remote += r;
        if n == home {
            c.remote_home = r;
        }
    }
    c
}

struct Cell {
    part: Part,
    secs: f64,
    commits: u64,
    sa_commits: u64,
}

/// Runs `order` under `iso` on `readers` connections to the home until
/// `max` transactions or `limit` have passed.
async fn run_cell(
    lay: &Layout,
    order: Order,
    iso: Iso,
    keys: Keys,
    readers: u64,
    max: u64,
    limit: Duration,
    w: Option<&WriterCounts>,
) -> Cell {
    let q = statements(order, keys);
    let claimed = Arc::new(AtomicU64::new(0));
    let w0 = w.map_or((0, 0), |w| {
        (
            w.done.load(Ordering::Relaxed),
            w.sa_done.load(Ordering::Relaxed),
        )
    });
    let t0 = Instant::now();
    let tasks: Vec<_> = (0..readers)
        .map(|_| {
            let claimed = Arc::clone(&claimed);
            let q = q.clone();
            let home = lay.home;
            tokio::spawn(async move {
                let mut c = Conn::new(opts(home, DB)).await.unwrap();
                c.query_drop(iso.session()).await.unwrap();
                let mut p = Part::default();
                while t0.elapsed() < limit && claimed.fetch_add(1, Ordering::Relaxed) < max {
                    let t = Instant::now();
                    let r = txn_once(&mut c, iso, &q).await;
                    p.lat_ms.push(t.elapsed().as_secs_f64() * 1000.0);
                    p.txns += 1;
                    match r {
                        Ok(v) => match check(order, iso, v) {
                            Some(true) => p.checked += 1,
                            Some(false) => {
                                p.checked += 1;
                                p.wrong += 1;
                                if p.wrong_examples.len() < 4 {
                                    p.wrong_examples.push(format!("{v:?}"));
                                }
                            }
                            None => {}
                        },
                        Err(e) => {
                            let mut words = e.split_whitespace();
                            let step = words.next().unwrap_or("?");
                            let num = words.next().unwrap_or("?");
                            if num == "1213" {
                                p.e1213 += 1;
                            }
                            let entry = p
                                .codes
                                .entry(format!("{step}:{num}"))
                                .or_insert_with(|| (0, e.chars().take(220).collect()));
                            entry.0 += 1;
                            if e.contains("Input/output")
                                || e.contains("broken pipe")
                                || e.contains("onnection")
                            {
                                tokio::time::sleep(Duration::from_millis(200)).await;
                                if let Ok(n) = Conn::new(opts(home, DB)).await {
                                    c = n;
                                    let _ = c.query_drop(iso.session()).await;
                                }
                            }
                        }
                    }
                }
                let _ = c.disconnect().await;
                p
            })
        })
        .collect();
    let mut all = Part::default();
    for t in tasks {
        let p = t.await.unwrap();
        all.txns += p.txns;
        all.e1213 += p.e1213;
        all.wrong += p.wrong;
        all.checked += p.checked;
        all.lat_ms.extend(p.lat_ms);
        for (k, (n, m)) in p.codes {
            let e = all.codes.entry(k).or_insert((0, m));
            e.0 += n;
        }
        for x in p.wrong_examples {
            if all.wrong_examples.len() < 4 {
                all.wrong_examples.push(x);
            }
        }
    }
    let secs = t0.elapsed().as_secs_f64();
    let w1 = w.map_or((0, 0), |w| {
        (
            w.done.load(Ordering::Relaxed),
            w.sa_done.load(Ordering::Relaxed),
        )
    });
    Cell {
        part: all,
        secs,
        commits: w1.0 - w0.0,
        sa_commits: w1.1 - w0.1,
    }
}

fn codes_text(c: &BTreeMap<String, (u64, String)>) -> String {
    c.iter()
        .map(|(k, (n, m))| format!("{k} x{n} ({m})"))
        .collect::<Vec<_>>()
        .join("; ")
}

fn cell_line(tag: &str, order: Order, iso: Iso, cell: &Cell, c0: Counters, c1: Counters) -> String {
    let p = &cell.part;
    let (p50, p99, max) = pct(&p.lat_ms);
    let others: BTreeMap<String, (u64, String)> = p
        .codes
        .iter()
        .filter(|(k, _)| !k.ends_with(":1213"))
        .map(|(k, v)| (k.clone(), v.clone()))
        .collect();
    let e1213: BTreeMap<String, (u64, String)> = p
        .codes
        .iter()
        .filter(|(k, _)| k.ends_with(":1213"))
        .map(|(k, v)| (k.clone(), v.clone()))
        .collect();
    let wrong = if p.checked > 0 || (iso.one_view() && check(order, iso, (0, 0)).is_some()) {
        format!("{}/{}", p.wrong, p.checked)
    } else {
        "n/a".to_owned()
    };
    format!(
        "rru: cell={tag} order={} iso={} txns={} e1213={} per1000={:.1} other_errors={} wrong={wrong} lat_ms(p50/p99/max)={p50:.1}/{p99:.1}/{max:.1} restarts=+{} aborts=+{} remote=+{} (home +{}) secs={:.1} commits/s={:.1} sa_writes/s={:.1} codes1213=[{}] other=[{}] wrong_examples={:?}",
        order.name(),
        iso.name(),
        p.txns,
        p.e1213,
        if p.txns == 0 {
            0.0
        } else {
            p.e1213 as f64 * 1000.0 / p.txns as f64
        },
        others.values().map(|x| x.0).sum::<u64>(),
        c1.restarts - c0.restarts,
        c1.aborts - c0.aborts,
        c1.remote - c0.remote,
        c1.remote_home - c0.remote_home,
        cell.secs,
        cell.commits as f64 / cell.secs,
        cell.sa_commits as f64 / cell.secs,
        codes_text(&e1213),
        codes_text(&others),
        p.wrong_examples
    )
}

fn pick_keys(lay: &Layout) -> (Keys, Option<i64>) {
    let away: Vec<u64> = lay
        .shards
        .iter()
        .filter(|(_, n)| **n != lay.home)
        .map(|(u, _)| *u)
        .collect();
    let here: Vec<u64> = lay
        .shards
        .iter()
        .filter(|(_, n)| **n == lay.home)
        .map(|(u, _)| *u)
        .collect();
    let a = away[0];
    let b = away
        .get(1)
        .copied()
        .or_else(|| here.first().copied())
        .unwrap();
    let ka = lay.keys_in(a);
    let kb = lay.keys_in(b);
    let keys = Keys {
        i: ka[0],
        j: kb[0],
        k2: ka[1],
    };
    let home_key = here.first().and_then(|u| lay.keys_in(*u).first().copied());
    println!(
        "rru: keys: i={} (unit {a}, gw{}), j={} (unit {b}, gw{}), k2={} (unit {a}); home-led key {home_key:?}",
        keys.i, lay.shards[&a], keys.j, lay.shards[&b], keys.k2
    );
    (keys, home_key)
}

/// `tools/live/stack.sh <args>` with `env` added.
fn stack(args: &[&str], env: &[(&str, &str)]) {
    let out = std::process::Command::new("bash")
        .arg(root().join("tools/live/stack.sh"))
        .args(args)
        .envs(env.iter().copied())
        .current_dir(root())
        .output()
        .expect("stack.sh runs");
    let text = format!(
        "{}{}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
    assert!(out.status.success(), "stack.sh {args:?}: {text}");
    println!("rru: stack.sh {args:?} {env:?}: {}", text.trim());
}

/// Restarts gateway `n` with its clock `offset_ms` ahead and waits until
/// the tenant's units are led as in `want` again.
async fn restart_with_offset(lay: &Layout, n: u64, offset_ms: i64, want: &BTreeMap<u64, u64>) {
    let gw = format!("gw{n}");
    stack(&["stop", &gw], &[]);
    let off = offset_ms.to_string();
    stack(
        &["start", &gw],
        &[("SPRIGDB_TEST_CLOCK_OFFSET_MS", off.as_str())],
    );
    let t0 = Instant::now();
    let mut stable_since: Option<Instant> = None;
    loop {
        let now = leader_map(&leaders(lay.tenant).await);
        if now == *want {
            let s = *stable_since.get_or_insert_with(Instant::now);
            if s.elapsed() >= Duration::from_secs(3) {
                break;
            }
        } else {
            stable_since = None;
        }
        if t0.elapsed() > Duration::from_secs(120) {
            println!("rru: after the restart of gw{n} the leaders are {now:?}, not {want:?}");
            break;
        }
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
    tokio::time::sleep(Duration::from_secs(3)).await;
    let mut clock = String::new();
    for g in 1..=GATEWAYS {
        let off = metric_with(g, "sprig_node_clock_offset_seconds", "").await;
        let ns = metric_with(g, "sprig_node_clock_not_serving", "").await;
        write!(
            clock,
            " gw{g}: offset {:.0} ms, not_serving {ns};",
            off * 1000.0
        )
        .unwrap();
    }
    println!(
        "rru: gw{n} restarted with offset {offset_ms} ms after {:.1}s; leaders {:?};{clock}",
        t0.elapsed().as_secs_f64(),
        leader_map(&leaders(lay.tenant).await)
    );
}

async fn total_on_home(home: u64) -> Option<i64> {
    let mut c = Conn::new(opts(home, DB)).await.unwrap();
    let t: Option<Option<i64>> = c
        .query_first(
            "SELECT (SELECT CAST(SUM(bal) AS SIGNED) FROM sa) + (SELECT CAST(SUM(bal) AS SIGNED) FROM ua)",
        )
        .await
        .unwrap();
    let _ = c.disconnect().await;
    t.flatten()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 6)]
#[ignore = "live: tools/live/stack.sh up 3 with placement on, SPRIGDB_ENGINE_SHARD_LEADERS=spread, SPRIGDB_ENGINE_REMOTE_PARTICIPANT=on, balancer off, and a tenant; fails today (1213s, SE2656) until rrview builds SE2657 (c): run it then"]
async fn a_read_only_repeatable_read_transaction_reading_a_shard_second_never_gets_1213() {
    let t0 = Instant::now();
    let lay = setup(Duration::from_secs(40)).await;
    let w = start_writers(lay.home, 2, 0.0, "repro");
    tokio::time::sleep(Duration::from_secs(1)).await;
    let c0 = counters(lay.home).await;
    let keys = Keys { i: 0, j: 1, k2: 2 };
    let cell = run_cell(
        &lay,
        Order::UaSa,
        Iso::RrRo,
        keys,
        2,
        400,
        Duration::from_secs(15),
        Some(&w.counts),
    )
    .await;
    let counts = w.counts.clone();
    stop_writers(w).await;
    let c1 = counters(lay.home).await;
    println!(
        "{}",
        cell_line("repro", Order::UaSa, Iso::RrRo, &cell, c0, c1)
    );
    let total = total_on_home(lay.home).await;
    println!(
        "rru: repro took {:.1}s; total on the home {total:?} (want {TOTAL}); writers {} commits",
        t0.elapsed().as_secs_f64(),
        counts.done.load(Ordering::Relaxed)
    );
    assert_eq!(total, Some(TOTAL), "the writers lost money");
    assert!(
        c1.remote_home > c0.remote_home,
        "no read of sa from the home {} was remote (leaders {:?}): the layout didn't reach the uncertainty window",
        lay.home,
        lay.shards
    );
    assert!(
        counts.sa_done.load(Ordering::Relaxed) > 0,
        "no writer committed into sa"
    );
    let p = &cell.part;
    assert_eq!(
        p.wrong, 0,
        "{} of {} read-only RR transactions read a wrong total: {:?}",
        p.wrong, p.checked, p.wrong_examples
    );
    assert_eq!(
        p.e1213,
        0,
        "{} of {} read-only RR transactions (START TRANSACTION READ ONLY; SUM(ua); SUM(sa); COMMIT, on the home gw{} with sa's shards led {:?}) ended with 1213 from the uncertainty window of their second statement (SE2657); restarts +{}, uncertainty aborts +{}; sample: {}",
        p.e1213,
        p.txns,
        lay.home,
        lay.shards,
        c1.restarts - c0.restarts,
        c1.aborts - c0.aborts,
        codes_text(&p.codes)
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
#[ignore = "live: tools/live/stack.sh up 3 with placement on, SPRIGDB_ENGINE_SHARD_LEADERS=spread, SPRIGDB_ENGINE_REMOTE_PARTICIPANT=on, balancer off, and a tenant; a measurement (rrorder)"]
async fn rr_uncertainty_reach() {
    let phases = env_or("RRU_PHASES", "cost,matrix,rate,offset");
    let has = |p: &str| phases.split(',').any(|x| x.trim() == p);
    let max: u64 = env_or("RRU_TXNS", "1000").parse().unwrap();
    let limit = Duration::from_secs(env_or("RRU_SECS", "60").parse().unwrap());
    let writers: i64 = env_or("RRU_WRITERS", "2").parse().unwrap();
    let mut lay = setup(Duration::from_secs(90)).await;
    map_keys(&mut lay).await;
    let (keys, home_key) = pick_keys(&lay);
    {
        let mut c = Conn::new(opts(lay.home, DB)).await.unwrap();
        for q in [
            format!(
                "EXPLAIN SELECT CAST(bal AS SIGNED) FROM sa WHERE id = {}",
                keys.i
            ),
            format!(
                "EXPLAIN SELECT CAST(bal AS SIGNED) FROM sa WHERE id = {}",
                keys.j
            ),
            "EXPLAIN SELECT CAST(SUM(bal) AS SIGNED) FROM sa".to_owned(),
            "EXPLAIN SELECT CAST(SUM(bal) AS SIGNED) FROM ua".to_owned(),
        ] {
            let rows: Vec<mysql_async::Row> = c.query(q.as_str()).await.unwrap();
            let text: Vec<String> = rows
                .iter()
                .map(|r| {
                    (0..r.len())
                        .map(|i| match r.as_ref(i) {
                            Some(mysql_async::Value::Bytes(b)) => {
                                String::from_utf8_lossy(b).into_owned()
                            }
                            other => format!("{other:?}"),
                        })
                        .collect::<Vec<_>>()
                        .join(" | ")
                })
                .collect();
            println!("rru: {q}: {}", text.join(" // "));
        }
        let _ = c.disconnect().await;
    }
    println!(
        "rru: phases {phases}; cells end at {max} txns or {}s; {writers} writers; voters {:?}",
        limit.as_secs(),
        lay.voters
    );

    if has("cost") {
        // Autocommit point reads, no writers, interleaved: a key on a
        // shard led away from the home, one in the tenant's own unit, and
        // one on a shard led on the home.
        let mut c = Conn::new(opts(lay.home, DB)).await.unwrap();
        let mut lat: BTreeMap<&str, Vec<f64>> = BTreeMap::new();
        let c0 = counters(lay.home).await;
        let n_each: u64 = env_or("RRU_COST_READS", "1000").parse().unwrap();
        let mut cands = vec![
            ("sa, led away", "sa", keys.i),
            ("ua, the tenant unit", "ua", 0),
        ];
        if let Some(k) = home_key {
            cands.push(("sa, led on the home", "sa", k));
        }
        for i in 0..n_each * cands.len() as u64 {
            let (what, t, k) = cands[(i % cands.len() as u64) as usize];
            let started = Instant::now();
            let r: Option<i64> = c
                .query_first(format!(
                    "SELECT CAST(bal AS SIGNED) FROM {t} WHERE id = {k}"
                ))
                .await
                .unwrap();
            lat.entry(what)
                .or_default()
                .push(started.elapsed().as_secs_f64() * 1000.0);
            assert!(r.is_some());
        }
        let c1 = counters(lay.home).await;
        for (what, v) in &lat {
            let (p50, p99, max) = pct(v);
            println!(
                "rru: cost autocommit point read on {what}: n={} lat_ms(p50/p99/max)={p50:.3}/{p99:.3}/{max:.3}",
                v.len()
            );
        }
        println!(
            "rru: cost phase (interleaved) remote reads +{} (home +{}), restarts +{}, aborts +{}",
            c1.remote - c0.remote,
            c1.remote_home - c0.remote_home,
            c1.restarts - c0.restarts,
            c1.aborts - c0.aborts
        );
        // Each kind alone, for its remote reads per statement.
        for (what, t, k) in &cands {
            let c0 = counters(lay.home).await;
            for _ in 0..200 {
                let _: Option<i64> = c
                    .query_first(format!(
                        "SELECT CAST(bal AS SIGNED) FROM {t} WHERE id = {k}"
                    ))
                    .await
                    .unwrap();
            }
            let c1 = counters(lay.home).await;
            println!(
                "rru: cost 200 point reads of {t} key {k} ({what}): remote reads +{} (home +{})",
                c1.remote - c0.remote,
                c1.remote_home - c0.remote_home
            );
        }
        // The same without writers in an RR READ ONLY transaction (ua;sa),
        // the quiet baseline of the matrix's transaction latency.
        for order in [Order::UaSa, Order::SaUa, Order::UaUa] {
            let c0 = counters(lay.home).await;
            let cell = run_cell(&lay, order, Iso::RrRo, keys, 2, 400, limit, None).await;
            let c1 = counters(lay.home).await;
            println!("{}", cell_line("quiet", order, Iso::RrRo, &cell, c0, c1));
        }
        let _ = c.disconnect().await;
    }

    if has("matrix") {
        let w = start_writers(lay.home, writers, 0.0, "matrix (full speed)");
        tokio::time::sleep(Duration::from_secs(2)).await;
        let mut c_prev = counters(lay.home).await;
        for iso in ISOS {
            for order in ORDERS {
                let cell = run_cell(&lay, order, iso, keys, 2, max, limit, Some(&w.counts)).await;
                let c1 = counters(lay.home).await;
                println!("{}", cell_line("matrix", order, iso, &cell, c_prev, c1));
                c_prev = c1;
            }
            println!(
                "rru: leaders now {:?}",
                leader_map(&leaders(lay.tenant).await)
            );
        }
        stop_writers(w).await;
    }

    if has("rate") {
        let rates: Vec<f64> = env_or("RRU_RATES", "1,10,100,0")
            .split(',')
            .filter_map(|v| v.trim().parse().ok())
            .collect();
        for sa_rate in rates {
            // 80% of the commits write sa.
            let total_rate = sa_rate / 0.8;
            let w = start_writers(
                lay.home,
                writers,
                total_rate,
                &format!("sa rate {sa_rate}/s"),
            );
            tokio::time::sleep(Duration::from_secs(2)).await;
            let mut c_prev = counters(lay.home).await;
            for order in [Order::UaSa, Order::SaUa] {
                let cell =
                    run_cell(&lay, order, Iso::RrRo, keys, 2, max, limit, Some(&w.counts)).await;
                let c1 = counters(lay.home).await;
                println!(
                    "{}",
                    cell_line(
                        &format!("rate-target-sa{sa_rate}"),
                        order,
                        Iso::RrRo,
                        &cell,
                        c_prev,
                        c1
                    )
                );
                c_prev = c1;
            }
            stop_writers(w).await;
        }
    }

    if has("offset") {
        // A node leading some of sa's shards but not the home.
        let want = leader_map(&leaders(lay.tenant).await);
        let mut per: BTreeMap<u64, usize> = BTreeMap::new();
        for n in lay.shards.values().filter(|n| **n != lay.home) {
            *per.entry(*n).or_default() += 1;
        }
        let x = per
            .iter()
            .max_by_key(|(_, c)| **c)
            .map(|(n, _)| *n)
            .unwrap();
        println!(
            "rru: offset node gw{x} (leads {} of sa's shards; the home is gw{})",
            per[&x], lay.home
        );
        let offsets: Vec<i64> = env_or("RRU_OFFSETS", "0,50,150")
            .split(',')
            .filter_map(|v| v.trim().parse().ok())
            .collect();
        let sa_rate: f64 = env_or("RRU_OFFSET_SA_RATE", "100").parse().unwrap();
        for off in offsets {
            restart_with_offset(&lay, x, off, &want).await;
            let w = start_writers(
                lay.home,
                writers,
                sa_rate / 0.8,
                &format!("offset {off} ms"),
            );
            tokio::time::sleep(Duration::from_secs(2)).await;
            let c0 = counters(lay.home).await;
            let cell = run_cell(
                &lay,
                Order::UaSa,
                Iso::RrRo,
                keys,
                2,
                max,
                limit,
                Some(&w.counts),
            )
            .await;
            let c1 = counters(lay.home).await;
            println!(
                "{}",
                cell_line(
                    &format!("offset{off}ms-gw{x}"),
                    Order::UaSa,
                    Iso::RrRo,
                    &cell,
                    c0,
                    c1
                )
            );
            let ns = metric_with(x, "sprig_node_clock_not_serving", "").await;
            println!("rru: offset {off} ms: gw{x} not_serving after the cell: {ns}");
            stop_writers(w).await;
        }
        restart_with_offset(&lay, x, 0, &want).await;
    }

    let total = total_on_home(lay.home).await;
    println!("rru: total on the home after the run: {total:?} (want {TOTAL})");
    let mut seen = BTreeSet::new();
    for n in lay.shards.values() {
        seen.insert(*n);
    }
    println!("rru: sa's shards were led on {seen:?}; home {}", lay.home);
    assert_eq!(total, Some(TOTAL), "the writers lost money");
}

/// What a locking-path cell checks across its reads.
#[derive(Clone, Copy, Debug)]
enum LockCheck {
    /// The first two reads are equal (the same table twice).
    Equal,
    /// The first two reads sum to the bank's total.
    Total,
    /// The first two sum to the total and the third repeats the first.
    TotalAndRepeat,
}

/// A locking-path cell: the session's isolation, the transaction's first
/// statement, its statements (`W:` marks a write; the rest read one
/// number), and what is checked.
struct LockForm {
    name: &'static str,
    session: &'static str,
    begin: &'static str,
    stmts: Vec<String>,
    check: LockCheck,
}

fn lock_forms() -> Vec<LockForm> {
    let sum = |t: &str| format!("SELECT CAST(SUM(bal) AS SIGNED) FROM {t}");
    let share = |t: &str| format!("SELECT CAST(SUM(bal) AS SIGNED) FROM {t} FOR SHARE");
    let ser = "SET SESSION TRANSACTION ISOLATION LEVEL SERIALIZABLE";
    let rr = "SET SESSION TRANSACTION ISOLATION LEVEL REPEATABLE READ";
    vec![
        LockForm {
            name: "SERIALIZABLE RO sa;sa",
            session: ser,
            begin: "START TRANSACTION READ ONLY",
            stmts: vec![sum("sa"), sum("sa")],
            check: LockCheck::Equal,
        },
        LockForm {
            name: "SERIALIZABLE RO sa;ua",
            session: ser,
            begin: "START TRANSACTION READ ONLY",
            stmts: vec![sum("sa"), sum("ua")],
            check: LockCheck::Total,
        },
        LockForm {
            name: "SERIALIZABLE RW sa;ua;W ua+0;sa",
            session: ser,
            begin: "BEGIN",
            stmts: vec![
                sum("sa"),
                sum("ua"),
                "W:UPDATE ua SET bal = bal + 0 WHERE id = 0".to_owned(),
                sum("sa"),
            ],
            check: LockCheck::TotalAndRepeat,
        },
        LockForm {
            name: "RR FOR SHARE sa;sa",
            session: rr,
            begin: "BEGIN",
            stmts: vec![share("sa"), share("sa")],
            check: LockCheck::Equal,
        },
        LockForm {
            name: "RR FOR SHARE sa;ua",
            session: rr,
            begin: "BEGIN",
            stmts: vec![share("sa"), share("ua")],
            check: LockCheck::Total,
        },
    ]
}

/// One locking-path transaction: the numbers read, or the error with its
/// step (`begin`, `s<n>`, `commit`).
async fn lock_txn(c: &mut Conn, f: &LockForm) -> Result<Vec<i64>, String> {
    c.query_drop(f.begin)
        .await
        .map_err(|e| format!("begin {}", code(&e)))?;
    // The statement it is at (1-based); 0: the commit.
    let mut at = 1;
    let mut out = Vec::new();
    let r = async {
        for (i, q) in f.stmts.iter().enumerate() {
            at = i + 1;
            if let Some(w) = q.strip_prefix("W:") {
                c.query_drop(w).await?;
            } else {
                let v: Option<Option<i64>> = c.query_first(q.as_str()).await?;
                out.push(v.flatten().unwrap_or(-1));
            }
        }
        at = 0;
        c.query_drop("COMMIT").await
    }
    .await;
    match r {
        Ok(()) => Ok(out),
        Err(e) => {
            let _ = c.query_drop("ROLLBACK").await;
            let step = if at == 0 {
                "commit".to_owned()
            } else {
                format!("s{at}")
            };
            Err(format!("{step} {}", code(&e)))
        }
    }
}

fn lock_ok(check: LockCheck, v: &[i64]) -> bool {
    match check {
        LockCheck::Equal => v[0] == v[1],
        LockCheck::Total => v[0] + v[1] == TOTAL,
        LockCheck::TotalAndRepeat => v[0] + v[1] == TOTAL && v[0] == v[2],
    }
}

/// Runs `f` on two connections to the home until `max` checked
/// (committed) transactions or `limit`, sampling `sa`'s leaders every
/// second.
async fn run_lock_cell(
    lay: &Layout,
    f: &Arc<LockForm>,
    max: u64,
    limit: Duration,
    w: &WriterCounts,
) -> (Cell, BTreeMap<String, u64>) {
    let claimed = Arc::new(AtomicU64::new(0));
    let w0 = (
        w.done.load(Ordering::Relaxed),
        w.sa_done.load(Ordering::Relaxed),
    );
    let t0 = Instant::now();
    let stop = Arc::new(AtomicBool::new(false));
    let sampler = {
        let stop = Arc::clone(&stop);
        let tenant = lay.tenant;
        tokio::spawn(async move {
            let mut seen: BTreeMap<String, u64> = BTreeMap::new();
            while !stop.load(Ordering::Relaxed) {
                let l = leader_map(&leaders(tenant).await);
                let shards: Vec<u64> = l
                    .iter()
                    .filter(|(u, _)| **u != tenant)
                    .map(|(_, n)| *n)
                    .collect();
                *seen
                    .entry(format!("tenant gw{:?} sa {shards:?}", l.get(&tenant)))
                    .or_default() += 1;
                tokio::time::sleep(Duration::from_secs(1)).await;
            }
            seen
        })
    };
    let tasks: Vec<_> = (0..2)
        .map(|_| {
            let claimed = Arc::clone(&claimed);
            let f = Arc::clone(f);
            let home = lay.home;
            tokio::spawn(async move {
                let mut c = Conn::new(opts(home, DB)).await.unwrap();
                c.query_drop(f.session).await.unwrap();
                let mut p = Part::default();
                while t0.elapsed() < limit && claimed.load(Ordering::Relaxed) < max {
                    let t = Instant::now();
                    let r = lock_txn(&mut c, &f).await;
                    p.lat_ms.push(t.elapsed().as_secs_f64() * 1000.0);
                    p.txns += 1;
                    match r {
                        Ok(v) => {
                            p.checked += 1;
                            claimed.fetch_add(1, Ordering::Relaxed);
                            if !lock_ok(f.check, &v) {
                                p.wrong += 1;
                                if p.wrong_examples.len() < 6 {
                                    p.wrong_examples.push(format!("{v:?}"));
                                }
                            }
                        }
                        Err(e) => {
                            let mut words = e.split_whitespace();
                            let step = words.next().unwrap_or("?");
                            let num = words.next().unwrap_or("?");
                            if num == "1213" {
                                p.e1213 += 1;
                            }
                            let entry = p
                                .codes
                                .entry(format!("{step}:{num}"))
                                .or_insert_with(|| (0, e.chars().take(220).collect()));
                            entry.0 += 1;
                            if e.contains("Input/output")
                                || e.contains("broken pipe")
                                || e.contains("onnection")
                            {
                                tokio::time::sleep(Duration::from_millis(200)).await;
                                if let Ok(n) = Conn::new(opts(home, DB)).await {
                                    c = n;
                                    let _ = c.query_drop(f.session).await;
                                }
                            }
                        }
                    }
                }
                let _ = c.disconnect().await;
                p
            })
        })
        .collect();
    let mut all = Part::default();
    for t in tasks {
        let p = t.await.unwrap();
        all.txns += p.txns;
        all.e1213 += p.e1213;
        all.wrong += p.wrong;
        all.checked += p.checked;
        all.lat_ms.extend(p.lat_ms);
        for (k, (n, m)) in p.codes {
            let e = all.codes.entry(k).or_insert((0, m));
            e.0 += n;
        }
        for x in p.wrong_examples {
            if all.wrong_examples.len() < 6 {
                all.wrong_examples.push(x);
            }
        }
    }
    stop.store(true, Ordering::Relaxed);
    let seen = sampler.await.unwrap();
    let secs = t0.elapsed().as_secs_f64();
    (
        Cell {
            part: all,
            secs,
            commits: w.done.load(Ordering::Relaxed) - w0.0,
            sa_commits: w.sa_done.load(Ordering::Relaxed) - w0.1,
        },
        seen,
    )
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
#[ignore = "live: tools/live/stack.sh up 3 and a tenant, in the layout RRU_LAYOUT names (L1-L4, SE2659's method); a measurement (rrorder, SE2659)"]
async fn serializable_reach() {
    let layout = env_or("RRU_LAYOUT", "L4");
    let spread = env_or("RRU_SPREAD", "1") == "1";
    let max: u64 = env_or("RRU_TXNS", "1000").parse().unwrap();
    let limit = Duration::from_secs(env_or("RRU_SECS", "60").parse().unwrap());
    let writers: i64 = env_or("RRU_WRITERS", "2").parse().unwrap();
    let lay = setup_as(Duration::from_secs(90), spread).await;
    println!(
        "rru: serializable reach, layout {layout}; cells end at {max} txns or {}s; {writers} writers at full speed",
        limit.as_secs()
    );
    let w = start_writers(lay.home, writers, 0.0, &format!("{layout} (full speed)"));
    tokio::time::sleep(Duration::from_secs(2)).await;
    let mut c_prev = counters(lay.home).await;
    let mut wrong_cells = Vec::new();
    for f in lock_forms() {
        let f = Arc::new(f);
        let (cell, seen) = run_lock_cell(&lay, &f, max, limit, &w.counts).await;
        let c1 = counters(lay.home).await;
        let p = &cell.part;
        let (p50, p99, mx) = pct(&p.lat_ms);
        println!(
            "rru: ser layout={layout} form={} txns={} checked={} wrong={} e1213={} lat_ms(p50/p99/max)={p50:.1}/{p99:.1}/{mx:.1} restarts=+{} aborts=+{} remote=+{} (home +{}) secs={:.1} commits/s={:.1} sa_writes/s={:.1} codes=[{}] wrong_examples={:?} leaders_seen={seen:?}",
            f.name,
            p.txns,
            p.checked,
            p.wrong,
            p.e1213,
            c1.restarts - c_prev.restarts,
            c1.aborts - c_prev.aborts,
            c1.remote - c_prev.remote,
            c1.remote_home - c_prev.remote_home,
            cell.secs,
            cell.commits as f64 / cell.secs,
            cell.sa_commits as f64 / cell.secs,
            codes_text(&p.codes),
            p.wrong_examples
        );
        if p.wrong > 0 {
            wrong_cells.push(format!("{}: {} of {}", f.name, p.wrong, p.checked));
        }
        c_prev = c1;
    }
    stop_writers(w).await;
    let total = total_on_home(lay.home).await;
    println!(
        "rru: ser layout={layout} total on the home after the run: {total:?} (want {TOTAL}); cells with wrong totals: {wrong_cells:?}"
    );
    assert_eq!(total, Some(TOTAL), "the writers lost money");
}

/// Writers for the failover run: transfers through the gateway `target`
/// names, reconnecting there when `epoch` moves or a call fails.
fn writer_dyn(
    target: Arc<AtomicU64>,
    epoch: Arc<AtomicU64>,
    seed: i64,
    w: WriterCounts,
) -> tokio::task::JoinHandle<Vec<String>> {
    tokio::spawn(async move {
        let mut my_gen = epoch.load(Ordering::Relaxed);
        let mut conn = Conn::new(opts(target.load(Ordering::Relaxed), DB))
            .await
            .unwrap();
        let mut errs: Vec<String> = Vec::new();
        let mut round = seed;
        while !w.stop.load(Ordering::Relaxed) {
            if epoch.load(Ordering::Relaxed) != my_gen {
                my_gen = epoch.load(Ordering::Relaxed);
                if let Ok(c) = Conn::new(opts(target.load(Ordering::Relaxed), DB)).await {
                    conn = c;
                }
            }
            round += 1;
            let (t1, a, t2, b) = match round % 10 {
                0 | 1 => ("ua", round * 7 % UA, "ua", (round * 13 + 5) % UA),
                2 | 3 => ("sa", round * 7 % SA, "sa", (round * 13 + 5) % SA),
                4..=6 => ("ua", round * 11 % UA, "sa", round * 17 % SA),
                _ => ("sa", round * 11 % SA, "ua", round * 17 % UA),
            };
            if t1 == t2 && a == b {
                continue;
            }
            let res = async {
                conn.query_drop("BEGIN").await?;
                conn.query_drop(format!("UPDATE {t1} SET bal = bal - 1 WHERE id = {a}"))
                    .await?;
                conn.query_drop(format!("UPDATE {t2} SET bal = bal + 1 WHERE id = {b}"))
                    .await?;
                conn.query_drop("COMMIT").await
            }
            .await;
            match res {
                Ok(()) => {
                    w.done.fetch_add(1, Ordering::Relaxed);
                    if t1 == "sa" || t2 == "sa" {
                        w.sa_done.fetch_add(1, Ordering::Relaxed);
                    }
                }
                Err(e) => {
                    w.failed.fetch_add(1, Ordering::Relaxed);
                    if errs.len() < 8 {
                        errs.push(code(&e));
                    }
                    let _ = conn.query_drop("ROLLBACK").await;
                    if matches!(e, mysql_async::Error::Io(_) | mysql_async::Error::Driver(_)) {
                        tokio::time::sleep(Duration::from_millis(200)).await;
                        if let Ok(c) = Conn::new(opts(target.load(Ordering::Relaxed), DB)).await {
                            conn = c;
                        }
                    }
                }
            }
        }
        let _ = conn.disconnect().await;
        errs
    })
}

/// Where a failover run is: 0 between failovers, 1 while the leader is
/// paused, 2 in the 20 s after it resumed.
const PHASES: [&str; 3] = ["rest", "pause", "after20s"];

#[tokio::test(flavor = "multi_thread", worker_threads = 10)]
#[ignore = "live: tools/live/stack.sh up 3 and a tenant at the defaults (RRU_LAYOUT=L1); a measurement (rrorder, SE2659)"]
async fn serializable_failover_reach() {
    let pauses: u64 = env_or("RRU_PAUSES", "6").parse().unwrap();
    let pause_s: u64 = env_or("RRU_PAUSE_S", "15").parse().unwrap();
    let writers: i64 = env_or("RRU_WRITERS", "2").parse().unwrap();
    let lay = setup_as(Duration::from_secs(90), false).await;
    let target = Arc::new(AtomicU64::new(
        (1..=GATEWAYS).find(|n| *n != lay.home).unwrap(),
    ));
    let epoch = Arc::new(AtomicU64::new(0));
    let phase = Arc::new(AtomicU64::new(0));
    let stop = Arc::new(AtomicBool::new(false));
    let counts = WriterCounts::new();
    let ws: Vec<_> = (0..writers)
        .map(|k| {
            writer_dyn(
                Arc::clone(&target),
                Arc::clone(&epoch),
                k * 1_000_003,
                counts.clone(),
            )
        })
        .collect();
    let c0 = counters(lay.home).await;
    // Per form and phase: txns, checked, wrong, 1213, other errors, codes.
    type Stat = (
        u64,
        u64,
        u64,
        u64,
        u64,
        BTreeMap<String, (u64, String)>,
        Vec<String>,
    );
    let forms: Vec<Arc<LockForm>> = lock_forms()
        .into_iter()
        .filter(|f| f.name.starts_with("SERIALIZABLE"))
        .map(Arc::new)
        .collect();
    let mut readers = Vec::new();
    for f in &forms {
        for _ in 0..2 {
            let f = Arc::clone(f);
            let (target, epoch, phase, stop) = (
                Arc::clone(&target),
                Arc::clone(&epoch),
                Arc::clone(&phase),
                Arc::clone(&stop),
            );
            readers.push(tokio::spawn(async move {
                let mut st: BTreeMap<&'static str, Stat> = BTreeMap::new();
                let mut my_gen = epoch.load(Ordering::Relaxed);
                let mut c = Conn::new(opts(target.load(Ordering::Relaxed), DB))
                    .await
                    .unwrap();
                c.query_drop(f.session).await.unwrap();
                while !stop.load(Ordering::Relaxed) {
                    if epoch.load(Ordering::Relaxed) != my_gen {
                        my_gen = epoch.load(Ordering::Relaxed);
                        if let Ok(n) = Conn::new(opts(target.load(Ordering::Relaxed), DB)).await {
                            c = n;
                            let _ = c.query_drop(f.session).await;
                        }
                    }
                    let ph = PHASES[phase.load(Ordering::Relaxed) as usize];
                    let r = lock_txn(&mut c, &f).await;
                    let e = st.entry(ph).or_default();
                    e.0 += 1;
                    match r {
                        Ok(v) => {
                            e.1 += 1;
                            if !lock_ok(f.check, &v) {
                                e.2 += 1;
                                if e.6.len() < 6 {
                                    e.6.push(format!("{v:?}"));
                                }
                            }
                        }
                        Err(m) => {
                            let mut words = m.split_whitespace();
                            let step = words.next().unwrap_or("?");
                            let num = words.next().unwrap_or("?");
                            if num == "1213" {
                                e.3 += 1;
                            } else {
                                e.4 += 1;
                            }
                            let x =
                                e.5.entry(format!("{step}:{num}"))
                                    .or_insert_with(|| (0, m.chars().take(200).collect()));
                            x.0 += 1;
                            if m.contains("Input/output")
                                || m.contains("broken pipe")
                                || m.contains("onnection")
                            {
                                tokio::time::sleep(Duration::from_millis(200)).await;
                                if let Ok(n) =
                                    Conn::new(opts(target.load(Ordering::Relaxed), DB)).await
                                {
                                    c = n;
                                    let _ = c.query_drop(f.session).await;
                                }
                            }
                        }
                    }
                }
                (f.name, st)
            }));
        }
    }
    let t0 = Instant::now();
    tokio::time::sleep(Duration::from_secs(10)).await;
    for i in 0..pauses {
        // The tenant's current leader is paused; clients go to another node.
        let mut leader = None;
        let tw = Instant::now();
        while tw.elapsed() < Duration::from_secs(90) {
            let l = leader_map(&leaders(lay.tenant).await);
            if let Some(n) = l.get(&lay.tenant) {
                leader = Some(*n);
                break;
            }
            tokio::time::sleep(Duration::from_millis(500)).await;
        }
        let Some(victim) = leader else {
            println!("rru: failover {i}: no tenant leader found in 90 s; skipped");
            continue;
        };
        let client = (1..=GATEWAYS).find(|n| *n != victim).unwrap();
        target.store(client, Ordering::Relaxed);
        epoch.fetch_add(1, Ordering::Relaxed);
        let before = leader_map(&leaders(lay.tenant).await);
        tokio::time::sleep(Duration::from_secs(2)).await;
        let gw = format!("gw{victim}");
        let g2 = gw.clone();
        phase.store(1, Ordering::Relaxed);
        tokio::task::spawn_blocking(move || stack(&["pause", &g2], &[]))
            .await
            .unwrap();
        let tp = t0.elapsed().as_secs_f64();
        tokio::time::sleep(Duration::from_secs(pause_s)).await;
        let g2 = gw.clone();
        tokio::task::spawn_blocking(move || stack(&["cont", &g2], &[]))
            .await
            .unwrap();
        phase.store(2, Ordering::Relaxed);
        let mid = leader_map(&leaders(lay.tenant).await);
        tokio::time::sleep(Duration::from_secs(20)).await;
        phase.store(0, Ordering::Relaxed);
        let after = leader_map(&leaders(lay.tenant).await);
        println!(
            "rru: failover {i}: paused gw{victim} at {tp:.1}s for {pause_s}s, clients on gw{client}; leaders before {before:?}; at SIGCONT {mid:?}; 20 s after {after:?}"
        );
        tokio::time::sleep(Duration::from_secs(5)).await;
    }
    stop.store(true, Ordering::Relaxed);
    let mut all: BTreeMap<(&'static str, &'static str), Stat> = BTreeMap::new();
    for r in readers {
        let (name, st) = r.await.unwrap();
        for (ph, v) in st {
            let e = all.entry((name, ph)).or_default();
            e.0 += v.0;
            e.1 += v.1;
            e.2 += v.2;
            e.3 += v.3;
            e.4 += v.4;
            for (k, (n, m)) in v.5 {
                e.5.entry(k).or_insert((0, m)).0 += n;
            }
            for x in v.6 {
                if e.6.len() < 6 {
                    e.6.push(x);
                }
            }
        }
    }
    counts.stop.store(true, Ordering::Relaxed);
    for h in ws {
        let errs = h.await.unwrap();
        println!("rru: failover writer errors (first): {errs:?}");
    }
    let c1 = counters(lay.home).await;
    let secs = t0.elapsed().as_secs_f64();
    let mut wrong_total = 0;
    for ((name, ph), v) in &all {
        wrong_total += v.2;
        println!(
            "rru: serf layout=L1-F form={name} phase={ph} txns={} checked={} wrong={} e1213={} other={} codes=[{}] wrong_examples={:?}",
            v.0,
            v.1,
            v.2,
            v.3,
            v.4,
            codes_text(&v.5),
            v.6
        );
    }
    println!(
        "rru: serf run {secs:.0}s, {pauses} pauses; writers {} commits ({} wrote sa), {} failed; restarts +{} aborts +{} remote +{}; wrong in all {wrong_total}",
        counts.done.load(Ordering::Relaxed),
        counts.sa_done.load(Ordering::Relaxed),
        counts.failed.load(Ordering::Relaxed),
        c1.restarts - c0.restarts,
        c1.aborts - c0.aborts,
        c1.remote - c0.remote
    );
    let total = total_on_home(target.load(Ordering::Relaxed)).await;
    println!("rru: serf total after the run: {total:?} (want {TOTAL})");
    assert_eq!(total, Some(TOTAL), "the writers lost money");
}
